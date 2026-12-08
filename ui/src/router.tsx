import { createRootRoute, createRoute, createRouter, lazyRouteComponent, redirect } from "@tanstack/react-router";
import { studioConfig } from "./api/client";
import { datasetSearch } from "./lib/dataset-search";
import { compareSearch, experimentsSearch } from "./lib/experiments";
import { scorersSearch } from "./lib/scorer-stats";
import { Layout } from "./routes/layout";

// Pages load on first visit (or on hover, with intent preloading) to keep the first
// download small.
const AgentsPage = lazyRouteComponent(() => import("./routes/agents"), "AgentsPage");
const ExperimentComparePage = lazyRouteComponent(() => import("./routes/experiment-compare"), "ExperimentComparePage");
const ExperimentPage = lazyRouteComponent(() => import("./routes/experiment"), "ExperimentPage");
const ExperimentsPage = lazyRouteComponent(() => import("./routes/experiments"), "ExperimentsPage");
const QueuePage = lazyRouteComponent(() => import("./routes/queue"), "QueuePage");
const ScorersPage = lazyRouteComponent(() => import("./routes/scorers"), "ScorersPage");
const QueuesPage = lazyRouteComponent(() => import("./routes/queues"), "QueuesPage");
const DatasetPage = lazyRouteComponent(() => import("./routes/dataset"), "DatasetPage");
const DatasetsPage = lazyRouteComponent(() => import("./routes/datasets"), "DatasetsPage");
const ApprovalsPage = lazyRouteComponent(() => import("./routes/approvals"), "ApprovalsPage");
const PlaygroundIndexPage = lazyRouteComponent(() => import("./routes/playground-index"), "PlaygroundIndexPage");
const PlaygroundPage = lazyRouteComponent(() => import("./routes/playground"), "PlaygroundPage");
const SettingsPage = lazyRouteComponent(() => import("./routes/settings"), "SettingsPage");
const TraceListPage = lazyRouteComponent(() => import("./routes/trace-list"), "TraceListPage");
const TracePage = lazyRouteComponent(() => import("./routes/trace"), "TracePage");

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

const datasetsRoute = createRoute({ getParentRoute: () => rootRoute, path: "/datasets", component: DatasetsPage });

const datasetRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/datasets/$datasetId",
  validateSearch: datasetSearch,
  component: DatasetPage,
});

const experimentsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/experiments",
  validateSearch: experimentsSearch,
  component: ExperimentsPage,
});

// Declared before `/experiments/$experimentId`: a static segment wins over a parameter
// anyway, but the order keeps that visible.
const experimentCompareRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/experiments/compare",
  validateSearch: compareSearch,
  component: ExperimentComparePage,
});

const experimentRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/experiments/$experimentId",
  component: ExperimentPage,
});

const scorersRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/scorers",
  validateSearch: scorersSearch,
  component: ScorersPage,
});

const queuesRoute = createRoute({ getParentRoute: () => rootRoute, path: "/annotation-queues", component: QueuesPage });

const queueRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/annotation-queues/$queueId",
  // The tab: entries to review (the default) or reviewed ones.
  validateSearch: (search: Record<string, unknown>): { status?: "reviewed" } =>
    search.status === "reviewed" ? { status: "reviewed" } : {},
  component: QueuePage,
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
  datasetsRoute,
  datasetRoute,
  experimentsRoute,
  experimentCompareRoute,
  experimentRoute,
  scorersRoute,
  queuesRoute,
  queueRoute,
  settingsRoute,
]);

export const router = createRouter({ routeTree, basepath: studioConfig.basePath, defaultPreload: "intent" });

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}
