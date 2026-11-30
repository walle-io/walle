import { screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../api/schema.gen";
import { json, pipeline, viewer } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

type DiscardView = components["schemas"]["DiscardView"];

const DISCARDS = /^discards$/iu;
const LOAD_MORE = /load more/iu;

const main = () => within(screen.getByRole("main"));

function discard(seq: number, over: Partial<DiscardView> = {}): DiscardView {
  return {
    seq,
    partition: 0,
    from: seq * 10,
    to: seq * 10 + 5,
    entries: 5,
    kind: "floor_raised",
    reason: "max_bytes",
    at: "2026-11-29T10:00:00Z",
    ...over,
  };
}

describe("discards table", () => {
  it("lists ranges with reason and kind and pages by seq", async () => {
    const afters: (string | null)[] = [];
    const first = Array.from({ length: 50 }, (_, i) =>
      discard(i + 1, i === 0 ? { kind: "skipped", reason: "max_age" } : {})
    );
    const { user } = await renderApp({
      path: "/pipelines/orders",
      me: viewer,
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
        "GET /api/v1/pipelines/orders/discards": (req) => {
          const after = new URL(req.url).searchParams.get("after");
          afters.push(after);
          return json(after === null ? first : [discard(51)]);
        },
      },
    });
    const table = within(await main().findByRole("table", { name: DISCARDS }));
    const row = within(table.getAllByRole("row")[1] as HTMLElement);
    expect(row.getByText("skipped")).toBeInTheDocument();
    expect(row.getByText("max_age")).toBeInTheDocument();
    expect(row.getByText("10 to 15")).toBeInTheDocument();
    expect(table.getAllByRole("row")).toHaveLength(51);
    await user.click(main().getByRole("button", { name: LOAD_MORE }));
    expect(await table.findByText("510 to 515")).toBeInTheDocument();
    expect(afters).toEqual([null, "50"]);
    expect(main().queryByRole("button", { name: LOAD_MORE })).toBeNull();
  });

  it("is hidden when the caller lacks the ReadDlq action", async () => {
    const requested: string[] = [];
    await renderApp({
      path: "/pipelines/orders",
      me: { ...viewer, role: null },
      routes: {
        "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
        "GET /api/v1/pipelines/orders/discards": (req) => {
          requested.push(req.url);
          return json([]);
        },
      },
    });
    expect(
      await main().findByRole("region", { name: "Backlog" })
    ).toBeInTheDocument();
    expect(main().queryByRole("region", { name: DISCARDS })).toBeNull();
    expect(requested).toEqual([]);
  });
});
