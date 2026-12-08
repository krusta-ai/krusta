import { Link, Outlet, useMatchRoute } from "@tanstack/react-router";
import { Activity, Bot, ClipboardCheck, Database, FlaskConical, Gauge, MessageSquare, Settings, ShieldCheck, type LucideIcon } from "lucide-react";
import type { ReactNode } from "react";
import { ApiError, getServer } from "@/api/client";
import { useHealth, useSuspendedRuns } from "@/api/queries";
import { ConnectPanel } from "@/components/connect";
import { serverHost } from "@/lib/servers";
import { cn, serverLabel } from "@/lib/utils";

function NavLink({
  to,
  icon: Icon,
  children,
  badge,
  exact = false,
  forceActive = false,
}: {
  to: "/agents" | "/playground" | "/traces" | "/approvals" | "/datasets" | "/experiments" | "/scorers" | "/annotation-queues" | "/settings";
  icon: LucideIcon;
  children: ReactNode;
  badge?: number | undefined;
  /** Active only on this exact path, not on paths below it. */
  exact?: boolean;
  /** Shown as active even on another route (Playground lives under /agents/$agentId). */
  forceActive?: boolean;
}) {
  return (
    <Link
      to={to}
      activeOptions={{ exact }}
      data-force-active={forceActive || undefined}
      className="group flex h-[34px] items-center gap-2.5 rounded-lg px-2 text-muted-foreground hover:bg-accent hover:text-foreground data-[status=active]:bg-accent data-[status=active]:text-foreground data-[force-active]:bg-accent data-[force-active]:text-foreground"
    >
      <Icon className="size-4 text-subtle group-data-[status=active]:text-ember group-data-[force-active]:text-ember" strokeWidth={1.8} aria-hidden />
      <span className="grow">{children}</span>
      {badge !== undefined && badge > 0 && (
        <span className="min-w-[18px] rounded-md bg-primary/16 px-1.5 text-center text-[11px] leading-[18px] font-semibold text-ember-soft">
          {badge}
        </span>
      )}
    </Link>
  );
}

function SectionLabel({ children }: { children: ReactNode }) {
  return <div className="px-2 pt-3.5 pb-1.5 text-xs text-subtle">{children}</div>;
}

function ServerStatus() {
  const { isSuccess, isError } = useHealth();
  const state = isSuccess ? "up" : isError ? "down" : "unknown";
  return (
    <div className="mt-1.5 flex items-center gap-2.5 rounded-[10px] border border-border bg-[#131316] p-2.5" role="status">
      <span className="relative grid size-7 place-items-center rounded-full bg-[#1d1d21] text-[11px] font-semibold text-soft">
        KD
        <span
          className={cn(
            "absolute -right-px -bottom-px size-[9px] rounded-full border-2 border-[#131316]",
            state === "up" ? "bg-[#22c55e]" : state === "down" ? "bg-error" : "bg-subtle",
          )}
        />
      </span>
      <span className="flex min-w-0 flex-col">
        <span className="text-xs font-medium">
          {{ up: "Server connected", down: "Server unreachable", unknown: "Connecting…" }[state]}
        </span>
        <span className="truncate text-[11px] text-subtle">{serverHost(getServer(), window.location.host)}</span>
      </span>
    </div>
  );
}

/** App shell: sidebar navigation and the current page. */
export function Layout() {
  const matchRoute = useMatchRoute();
  const inPlayground = matchRoute({ to: "/agents/$agentId" }) !== false;
  // Count of runs waiting for a decision, for the Approvals badge. Quietly absent when the
  // server cannot list runs.
  const waiting = useSuspendedRuns(10_000);
  // A network failure (not an error answer) before any successful check means no server:
  // offer the connect form. Once the server answered, a failed poll (for example while
  // `krusta dev` restarts it) only turns the status dot red and keeps the page mounted.
  const { error, data } = useHealth();
  const unreachable = data === undefined && error instanceof ApiError && error.code === "network";
  const host = serverHost(getServer(), window.location.host);

  return (
    <div className="flex h-full max-md:flex-col">
      <nav
        aria-label="Main"
        className="flex w-[232px] shrink-0 flex-col gap-0.5 border-r border-border bg-sidebar p-3 max-md:w-full max-md:flex-row max-md:flex-wrap max-md:items-center max-md:border-r-0 max-md:border-b"
      >
        <Link to="/agents" className="mb-2 flex items-center gap-2.5 rounded-lg p-2">
          <span className="grid size-8 place-items-center rounded-lg bg-primary">
            <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#0b0b0c" strokeWidth="2.6" strokeLinecap="round" aria-hidden>
              <path d="M7 4v16M7 12l9-8M10 10l7 10" />
            </svg>
          </span>
          <span className="flex min-w-0 flex-col">
            <span className="text-sm font-semibold">krusta studio</span>
            <span className="truncate text-xs text-subtle">{serverLabel(host, host.replace(/:\d+$/, ""))}</span>
          </span>
        </Link>
        <SectionLabel>Build</SectionLabel>
        <NavLink to="/agents" icon={Bot} exact>
          Agents
        </NavLink>
        <NavLink to="/playground" icon={MessageSquare} forceActive={inPlayground}>
          Playground
        </NavLink>
        <SectionLabel>Observe</SectionLabel>
        <NavLink to="/traces" icon={Activity}>
          Traces
        </NavLink>
        <NavLink to="/approvals" icon={ShieldCheck} badge={waiting.data?.items.length}>
          Approvals
        </NavLink>
        <SectionLabel>Evaluate</SectionLabel>
        <NavLink to="/datasets" icon={Database}>
          Datasets
        </NavLink>
        <NavLink to="/experiments" icon={FlaskConical}>
          Experiments
        </NavLink>
        <NavLink to="/scorers" icon={Gauge}>
          Scorers
        </NavLink>
        <NavLink to="/annotation-queues" icon={ClipboardCheck}>
          Annotation queues
        </NavLink>
        <div className="grow max-md:hidden" />
        <NavLink to="/settings" icon={Settings}>
          Settings
        </NavLink>
        <div className="max-md:hidden">
          <ServerStatus />
        </div>
      </nav>
      <main className="flex min-w-0 grow flex-col overflow-auto">
        {unreachable ? <ConnectPanel /> : <Outlet />}
      </main>
    </div>
  );
}
