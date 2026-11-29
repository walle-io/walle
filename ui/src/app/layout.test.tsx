import { screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import {
  anonymous,
  json,
  pipeline,
  reader,
  source,
  viewer,
} from "../test/fixtures";
import { renderApp } from "../test/render-app";

const ORDERS = /orders/u;
const MAIN_SOURCE = /main/u;

const routes = {
  "GET /api/v1/pipelines": () =>
    json([pipeline("orders"), pipeline("billing", "paused")]),
  "GET /api/v1/sources": () => json([source("main")]),
};

function stubWidth(desktop: boolean) {
  vi.stubGlobal(
    "matchMedia",
    (query: string) =>
      ({
        matches: desktop,
        media: query,
        onchange: null,
        addEventListener: () => undefined,
        removeEventListener: () => undefined,
        addListener: () => undefined,
        removeListener: () => undefined,
        dispatchEvent: () => false,
      }) as MediaQueryList
  );
}

describe("layout", () => {
  it("renders nav links the user can use", async () => {
    stubWidth(true);
    await renderApp({ me: viewer, routes });
    const nav = screen.getByRole("navigation", { name: "Main" });
    expect(within(nav).getByRole("link", { name: "Overview" })).toHaveAttribute(
      "href",
      "/"
    );
    expect(
      within(nav).getByRole("link", { name: "Backfills" })
    ).toHaveAttribute("href", "/backfills");
    const orders = await within(nav).findByRole("link", { name: ORDERS });
    expect(orders).toHaveAttribute("href", "/pipelines/orders");
    expect(
      within(nav).getAllByRole("link", { name: "DLQ" })[0]
    ).toHaveAttribute("href", "/pipelines/orders?tab=dlq");
    // A viewer without data:read never sees the tail.
    expect(within(nav).queryByRole("link", { name: "Tail" })).toBeNull();
    expect(
      within(nav).getByRole("link", { name: MAIN_SOURCE })
    ).toHaveAttribute("href", "/sources/main/schemas");
  });

  it("shows the tail link with data:read", async () => {
    stubWidth(true);
    await renderApp({ me: reader, routes });
    const nav = screen.getByRole("navigation", { name: "Main" });
    await within(nav).findByRole("link", { name: ORDERS });
    expect(
      within(nav).getAllByRole("link", { name: "Tail" })[0]
    ).toHaveAttribute("href", "/pipelines/orders?tab=tail");
  });

  it('shows "local access (no auth)" for anonymous', async () => {
    stubWidth(true);
    await renderApp({ me: anonymous, routes });
    expect(screen.getByText("local access (no auth)")).toBeInTheDocument();
  });

  it("shows the subject and role for a signed-in principal", async () => {
    stubWidth(true);
    await renderApp({ me: viewer, routes });
    expect(screen.getByText("ci-token")).toBeInTheDocument();
    expect(screen.getByText("viewer")).toBeInTheDocument();
  });

  it("collapses to a drawer button under md", async () => {
    stubWidth(false);
    const { user } = await renderApp({ me: viewer, routes });
    expect(screen.queryByRole("navigation", { name: "Main" })).toBeNull();
    await user.click(screen.getByRole("button", { name: "Open navigation" }));
    const drawer = screen.getByRole("dialog", { name: "Navigation" });
    const nav = within(drawer).getByRole("navigation", { name: "Main" });
    await user.click(within(nav).getByRole("link", { name: "Backfills" }));
    expect(screen.queryByRole("dialog", { name: "Navigation" })).toBeNull();
  });
});
