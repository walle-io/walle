import { cleanup, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { backlog, json, operator, pipeline } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

const BYTES_METER = /^size used$/iu;
const MESSAGES_METER = /^messages used$/iu;
const AGE_METER = /^oldest used$/iu;

const BLOCK_POLICY = /block its source at a limit/u;
const SHARED = /written before log namespaces/u;
const DISCARD_POLICY = /discard the oldest changes at a limit/u;

const main = () => within(screen.getByRole("main"));

async function open(b: ReturnType<typeof backlog>) {
  const p = pipeline("orders");
  p.backlog = b;
  await renderApp({
    path: "/pipelines/orders",
    me: operator,
    routes: {
      "GET /api/v1/pipelines/orders": () => json(p),
      "GET /api/v1/pipelines/orders/discards": () => json([]),
    },
  });
  return within(await main().findByRole("region", { name: "Backlog" }));
}

describe("backlog panel", () => {
  it("shows each set limit as a usage bar and the policy", async () => {
    const panel = await open(
      backlog({
        changes: 500,
        bytes: 9 * 1024 ** 3,
        oldest_age_secs: 120,
        discarded: 7,
        limits: {
          max_messages: 1000,
          max_bytes: 10 * 1024 ** 3,
          max_age_secs: 3600,
          discard: "old",
        },
        state: "discarding",
      })
    );
    expect(
      panel.getByRole("progressbar", { name: MESSAGES_METER })
    ).toHaveAttribute("value", "50");
    expect(
      panel.getByRole("progressbar", { name: BYTES_METER })
    ).toHaveAttribute("value", "90");
    expect(panel.getByRole("progressbar", { name: AGE_METER })).toHaveAttribute(
      "value",
      "3"
    );
    expect(panel.getByText("9 GiB of 10 GiB (90%)")).toBeInTheDocument();
    expect(panel.getByText("discarding the oldest")).toBeInTheDocument();
    expect(panel.getByText(DISCARD_POLICY)).toHaveTextContent(
      "7 entries discarded so far"
    );
  });

  it('unset limits read "no limit"', async () => {
    const panel = await open(backlog({ changes: 5 }));
    expect(panel.getAllByText("no limit")).toHaveLength(3);
    expect(panel.queryByRole("progressbar")).toBeNull();
    expect(panel.getByText(BLOCK_POLICY)).toBeInTheDocument();
  });

  it("shows the shared remainder only while it is not drained", async () => {
    const draining = await open(
      backlog({ changes: 1500, shared_changes: 1200 })
    );
    expect(draining.getByText(SHARED)).toHaveTextContent(
      "1,200 of these changes were written before log namespaces"
    );
    cleanup();
    const drained = await open(backlog({ changes: 300, shared_changes: 0 }));
    expect(drained.queryByText(SHARED)).toBeNull();
  });
});
