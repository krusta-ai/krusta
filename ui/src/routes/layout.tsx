import { useQuery } from "@tanstack/react-query";
import { Link, Outlet } from "@tanstack/react-router";
import { health } from "../api/client";

function HealthDot() {
  const { isSuccess, isError } = useQuery({
    queryKey: ["health"],
    queryFn: ({ signal }) => health(signal),
    refetchInterval: 10_000,
    retry: false,
  });
  const state = isSuccess ? "up" : isError ? "down" : "unknown";
  const label = { up: "Server connected", down: "Server unreachable", unknown: "Connecting" }[state];
  return (
    <div className="health" title={label}>
      <span className={`dot dot-${state}`} aria-hidden />
      {label}
    </div>
  );
}

/** App shell: sidebar navigation and the current page. */
export function Layout() {
  return (
    <div className="shell">
      <nav className="sidebar" aria-label="Main">
        <Link to="/agents" className="brand">
          <img src={`${import.meta.env.BASE_URL}favicon.svg`} alt="" width={22} height={22} />
          <span>
            krusta <em>studio</em>
          </span>
        </Link>
        <Link to="/agents" className="nav-link" activeProps={{ className: "active" }}>
          Agents
        </Link>
        <Link to="/traces" className="nav-link" activeProps={{ className: "active" }}>
          Traces
        </Link>
        <div className="spacer" />
        <Link to="/settings" className="nav-link" activeProps={{ className: "active" }}>
          Settings
        </Link>
        <HealthDot />
      </nav>
      <main className="content">
        <Outlet />
      </main>
    </div>
  );
}
