import type { QueryClient } from "@tanstack/react-query";
import type { RouterHistory } from "@tanstack/react-router";
import {
  createRootRouteWithContext,
  createRoute,
  createRouter,
  Outlet,
} from "@tanstack/react-router";
import { setAuthHooks } from "../api/client";
import type { Principal } from "../auth/me";
import { ME_KEY } from "../auth/me";
import type { BackfillStateFilter } from "../pages/backfills/states";
import { BACKFILL_STATES } from "../pages/backfills/states";
import { OverviewPage } from "../pages/overview/overview-page";
import type { ReplayState } from "../pages/replays/queries";
import { REPLAY_STATES } from "../pages/replays/queries";
import { ErrorView } from "./error-view";
import { Layout } from "./layout";
import { NotFound } from "./not-found";
import { safeReturnTo } from "./return-to";

export interface RouterContext {
  queryClient: QueryClient;
}

export type PipelineTab = "overview" | "dlq" | "tail" | "try";
const PIPELINE_TABS: readonly string[] = ["overview", "dlq", "tail", "try"];

export type DlqStatus = "retrying" | "dead";

export interface PipelineSearch {
  partition?: number;
  status?: DlqStatus;
  tab?: PipelineTab;
}

/** `?tab=` of the pipeline page (unknown is the overview), and the DLQ filters `status` and `partition`. */
export function parsePipelineSearch(
  search: Record<string, unknown>
): PipelineSearch {
  const { tab, status, partition } = search;
  const out: PipelineSearch = {};
  if (
    typeof tab === "string" &&
    PIPELINE_TABS.includes(tab) &&
    tab !== "overview"
  ) {
    out.tab = tab as PipelineTab;
  }
  if (status === "retrying" || status === "dead") {
    out.status = status;
  }
  const n = typeof partition === "string" ? Number(partition) : partition;
  if (typeof n === "number" && Number.isInteger(n) && n >= 0) {
    out.partition = n;
  }
  return out;
}

export interface BackfillsSearch {
  source?: string;
  state?: BackfillStateFilter;
}

/** `?source=` and `?state=` of the backfills page; unknown or empty values are dropped. */
export function parseBackfillsSearch(
  search: Record<string, unknown>
): BackfillsSearch {
  const { source, state } = search;
  const out: BackfillsSearch = {};
  if (typeof source === "string" && source !== "") {
    out.source = source;
  }
  if (
    typeof state === "string" &&
    (BACKFILL_STATES as readonly string[]).includes(state)
  ) {
    out.state = state as BackfillStateFilter;
  }
  return out;
}

export interface ReplaysSearch {
  pipeline?: string;
  state?: ReplayState;
}

/** `?pipeline=` and `?state=` of the replays page; unknown or empty values are dropped. */
export function parseReplaysSearch(
  search: Record<string, unknown>
): ReplaysSearch {
  const { pipeline, state } = search;
  const out: ReplaysSearch = {};
  if (typeof pipeline === "string" && pipeline !== "") {
    out.pipeline = pipeline;
  }
  if (
    typeof state === "string" &&
    (REPLAY_STATES as readonly string[]).includes(state)
  ) {
    out.state = state as ReplayState;
  }
  return out;
}

/** `?table=` (`schema.table`) of the schema history page; empty is dropped. */
export function parseSchemasSearch(search: Record<string, unknown>): {
  table?: string;
} {
  return typeof search.table === "string" && search.table !== ""
    ? { table: search.table }
    : {};
}

export interface SignInSearch {
  error?: "idp_unavailable" | "no_role" | "sign_in_failed";
  return_to?: string;
}

/**
 * `?return_to=` of the sign-in page, made safe (`safeReturnTo`); absent stays absent. `?error=` is
 * what `/auth/login` and the OIDC callback send when they refuse a sign-in; other values are dropped.
 */
export function parseSignInSearch(
  search: Record<string, unknown>
): SignInSearch {
  const out: SignInSearch = {};
  if (search.return_to !== undefined) {
    out.return_to = safeReturnTo(search.return_to);
  }
  if (
    search.error === "idp_unavailable" ||
    search.error === "no_role" ||
    search.error === "sign_in_failed"
  ) {
    out.error = search.error;
  }
  return out;
}

const rootRoute = createRootRouteWithContext<RouterContext>()({
  component: Outlet,
  notFoundComponent: NotFound,
});

/** Every signed-in page: waits for `/me` and draws the shell. */
const appRoute = createRoute({
  getParentRoute: () => rootRoute,
  id: "app",
  component: Layout,
});

const overviewRoute = createRoute({
  getParentRoute: () => appRoute,
  path: "/",
  component: OverviewPage,
});

const pipelineRoute = createRoute({
  getParentRoute: () => appRoute,
  path: "/pipelines/$pipeline",
  validateSearch: parsePipelineSearch,
}).lazy(() => import("./routes/pipeline.lazy").then((m) => m.Route));

const backfillsRoute = createRoute({
  getParentRoute: () => appRoute,
  path: "/backfills",
  validateSearch: parseBackfillsSearch,
}).lazy(() => import("./routes/backfills.lazy").then((m) => m.Route));

const replaysRoute = createRoute({
  getParentRoute: () => appRoute,
  path: "/replays",
  validateSearch: parseReplaysSearch,
}).lazy(() => import("./routes/replays.lazy").then((m) => m.Route));

const replayRoute = createRoute({
  getParentRoute: () => appRoute,
  path: "/replays/$replay",
}).lazy(() => import("./routes/replay.lazy").then((m) => m.Route));

const schemasRoute = createRoute({
  getParentRoute: () => appRoute,
  path: "/sources/$source/schemas",
  validateSearch: parseSchemasSearch,
}).lazy(() => import("./routes/schemas.lazy").then((m) => m.Route));

const signInRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/sign-in",
  validateSearch: parseSignInSearch,
}).lazy(() => import("./routes/sign-in.lazy").then((m) => m.Route));

const signedOutRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/signed-out",
}).lazy(() => import("./routes/signed-out.lazy").then((m) => m.Route));

export const routeTree = rootRoute.addChildren([
  appRoute.addChildren([
    overviewRoute,
    pipelineRoute,
    backfillsRoute,
    replaysRoute,
    replayRoute,
    schemasRoute,
  ]),
  signInRoute,
  signedOutRoute,
]);

export function createAppRouter({
  queryClient,
  history,
}: {
  queryClient: QueryClient;
  history?: RouterHistory;
}) {
  const router = createRouter({
    routeTree,
    history,
    context: { queryClient },
    defaultErrorComponent: ErrorView,
    defaultPreload: "intent",
    defaultPreloadStaleTime: 0,
    scrollRestoration: true,
  });
  setAuthHooks({
    csrfToken: () =>
      queryClient.getQueryData<Principal>(ME_KEY)?.session?.csrf_token,
    onUnauthorized() {
      const { pathname, href } = router.state.location;
      // Already on a page that needs no session: nothing to redirect (no loop).
      if (pathname === "/sign-in" || pathname === "/signed-out") {
        return;
      }
      queryClient.clear();
      router.navigate({
        to: "/sign-in",
        search: { return_to: safeReturnTo(href) },
        replace: true,
      });
    },
  });
  return router;
}

export type AppRouter = ReturnType<typeof createAppRouter>;

declare module "@tanstack/react-router" {
  interface Register {
    router: AppRouter;
  }
}
