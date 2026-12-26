import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  createMemoryHistory,
  createRootRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import { act, render } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { vi } from "vitest";
import type { components } from "../api/schema.gen";
import { App } from "../app/app";
import { createAppRouter } from "../app/router";
import { fakeFetch } from "./fake-fetch";
import { json, logStatus } from "./fixtures";

type Principal = components["schemas"]["Principal"];
type Handler = (req: Request) => Response | Promise<Response>;

export function testQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: Number.POSITIVE_INFINITY },
    },
  });
}

/** Renders the whole app at `path` with `me` signed in and the API answered from `routes`. */
export async function renderApp({
  path = "/",
  me,
  routes = {},
}: {
  path?: string;
  me?: Principal;
  routes?: Record<string, Handler>;
}) {
  vi.stubGlobal(
    "fetch",
    fakeFetch({
      "GET /api/v1/me": () =>
        me ? json(me) : json({ title: "Unauthorized", status: 401 }, 401),
      "GET /api/v1/pipelines": () => json([]),
      "GET /api/v1/sources": () => json([]),
      "GET /api/v1/instances": () => json([]),
      "GET /api/v1/cluster": () =>
        json({ mode: "single", members: [], leases: [] }),
      "GET /api/v1/log": () => json(logStatus()),
      "GET /api/v1/replays": () => json([]),
      ...routes,
    })
  );
  const queryClient = testQueryClient();
  if (me) {
    queryClient.setQueryData(["me"], me);
  }
  const router = createAppRouter({
    queryClient,
    history: createMemoryHistory({ initialEntries: [path] }),
  });
  const user = userEvent.setup();
  await act(async () => {
    render(<App queryClient={queryClient} router={router} />);
    await router.load();
  });
  return { router, user, queryClient };
}

/** Renders `ui` as the only route of a router at `path`, for components that need router context. */
export async function renderInRouter(ui: ReactNode, { path = "/" } = {}) {
  const queryClient = testQueryClient();
  const router = createRouter({
    routeTree: createRootRoute({ component: () => ui }),
    history: createMemoryHistory({ initialEntries: [path] }),
  });
  await act(async () => {
    render(
      <QueryClientProvider client={queryClient}>
        <RouterProvider router={router} />
      </QueryClientProvider>
    );
    await router.load();
  });
  return { router, queryClient };
}
