import { screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { json, operator, pipeline, viewer } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";
import { replay } from "../replays/fixtures";

const START = /^start replay$/iu;
const NONE = /no replays of this pipeline/iu;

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

  it("starts a replay of this pipeline", async () => {
    const { user } = await open(operator, []);
    const p = await panel();
    expect(await p.findByText(NONE)).toBeInTheDocument();
    await user.click(p.getByRole("button", { name: START }));
    const dialog = within(await screen.findByRole("dialog"));
    await dialog.findByRole("option", { name: "audit" });
    expect(dialog.getByLabelText("Pipeline")).toHaveValue("orders");
  });

  it("offers a viewer no start", async () => {
    await open(viewer, []);
    const p = await panel();
    expect(await p.findByText(NONE)).toBeInTheDocument();
    expect(p.queryByRole("button", { name: START })).toBeNull();
  });
});
