import { createRootRoute, createRoute, createRouter, redirect } from "@tanstack/react-router";
import { Layout } from "./routes/layout";
import { AgentsPage } from "./routes/agents";
import { ApprovalsPage } from "./routes/approvals";
import { PlaygroundIndexPage } from "./routes/playground-index";
import { PlaygroundPage } from "./routes/playground";
import { SettingsPage } from "./routes/settings";
import { TraceListPage } from "./routes/trace-list";
import { TracePage } from "./routes/trace";

const rootRoute = createRootRoute({ component: Layout });

const indexRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/",
  beforeLoad: () => {
    // eslint-disable-next-line @typescript-eslint/only-throw-error -- TanStack Router API.
    throw redirect({ to: "/agents" });
  },
});

const agentsRoute = createRoute({ getParentRoute: () => rootRoute, path: "/agents", component: AgentsPage });

export const playgroundRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/agents/$agentId",
  component: PlaygroundPage,
});

const playgroundIndexRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/playground",
  component: PlaygroundIndexPage,
});

const approvalsRoute = createRoute({ getParentRoute: () => rootRoute, path: "/approvals", component: ApprovalsPage });

export const traceListRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/traces",
  validateSearch: (search: Record<string, unknown>): { agent?: string } =>
    typeof search.agent === "string" && search.agent !== "" ? { agent: search.agent } : {},
  component: TraceListPage,
});

export const traceRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/traces/$traceId",
  component: TracePage,
});

const settingsRoute = createRoute({ getParentRoute: () => rootRoute, path: "/settings", component: SettingsPage });

const routeTree = rootRoute.addChildren([
  indexRoute,
  agentsRoute,
  playgroundRoute,
  playgroundIndexRoute,
  approvalsRoute,
  traceListRoute,
  traceRoute,
  settingsRoute,
]);

export const router = createRouter({ routeTree, basepath: "/studio", defaultPreload: "intent" });

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}
