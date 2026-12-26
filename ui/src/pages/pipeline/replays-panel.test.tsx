import { act, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { json, operator, pipeline, viewer } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";
import { replay } from "../replays/fixtures";

const START = /^start replay$/iu;
const NONE = /no replays of this pipeline/iu;
const STALE = /showing them as last read/iu;

function open(me: typeof operator, replays: unknown[], seen: string[] = []) {
  return renderApp({
    path: "/pipelines/orders",
    me,
    routes: {
      "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
      "GET /api/v1/pipelines": () =>
        json([pipeline("orders"), pipeline("audit")]),
      "GET /api/v1/pipelines/orders/discards": () => json([]),
      "GET /api/v1/replays": (req) => {
        seen.push(new URL(req.url).search);
        return json(replays);
      },
    },
  });
}

const panel = async () =>
  within(await screen.findByRole("region", { name: "Replays" }));

describe("pipeline replays panel", () => {
  it("shows every open replay and the most recent ended ones", async () => {
    const seen: string[] = [];
    const ended = [9, 8, 7, 6, 5].map((n) =>
      replay(`rp-${n}`, { state: "completed" })
    );
    await open(operator, [...ended, replay("rp-1")], seen);
    const p = await panel();
    expect(await p.findByText("rp-1")).toBeInTheDocument();
    expect(seen[0]).toBe("?pipeline=orders");
    expect(p.getByText("rp-7")).toBeInTheDocument();
    expect(p.queryByText("rp-6")).toBeNull();
    expect(p.getByRole("link", { name: "All replays" })).toHaveAttribute(
      "href",
      "/replays?pipeline=orders"
    );
  });

  it("says in short why a replay waits", async () => {
    const waiting = {
      reason: "no_instance" as const,
      message: "no running instance can deliver it",
      since: "2026-12-01T10:00:00Z",
      attempts: null,
    };
    await open(operator, [replay("rp-1", { waiting })]);
    expect(await screen.findByText("no instance can run it")).toBeVisible();
  });

  it("shows that an ended replay lost changes", async () => {
    const warning = "3 changes may not have reached the target";
    await open(operator, [replay("rp-1", { state: "failed", warning })]);
    expect(await (await panel()).findByText(warning)).toBeVisible();
  });

  it("starts a replay of this pipeline", async () => {
    const { user } = await open(operator, []);
    const p = await panel();
    expect(await p.findByText(NONE)).toBeInTheDocument();
    await user.click(p.getByRole("button", { name: START }));
    const dialog = within(await screen.findByRole("dialog"));
    await dialog.findByRole("option", { name: "audit" });
    expect(dialog.getByLabelText("Pipeline")).toHaveValue("orders");
  });

  it("says when a refresh fails", async () => {
    const { queryClient } = await open(operator, [replay("rp-1")]);
    const p = await panel();
    await p.findByText("rp-1");
    vi.stubGlobal("fetch", () => Promise.reject(new TypeError("offline")));
    await act(() => queryClient.invalidateQueries({ queryKey: ["replays"] }));
    expect(await p.findByText(STALE)).toBeInTheDocument();
    expect(p.getByText("rp-1")).toBeInTheDocument();
  });

  it("keeps a cancel's question when its row is gone", async () => {
    const replays = [replay("rp-1")];
    const { user, queryClient } = await open(operator, replays);
    const p = await panel();
    await user.click(await p.findByRole("button", { name: "Cancel rp-1" }));
    replays.length = 0;
    await act(() => queryClient.invalidateQueries({ queryKey: ["replays"] }));
    expect(await p.findByText(NONE)).toBeInTheDocument();
    expect(screen.getByRole("dialog")).toHaveTextContent("Cancel rp-1?");
  });

  it("offers a viewer no start", async () => {
    await open(viewer, []);
    const p = await panel();
    expect(await p.findByText(NONE)).toBeInTheDocument();
    expect(p.queryByRole("button", { name: START })).toBeNull();
  });
});
