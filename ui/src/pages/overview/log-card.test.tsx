import { screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { json, logStatus, operator } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

const SIZE = /^size$/iu;
const ENTRIES = /^entries$/iu;
const OLDEST = /^oldest$/iu;
const ORPHANS = /orphaned groups/iu;

const main = () => within(screen.getByRole("main"));

describe("log card", () => {
  it("shows size, entries, oldest age and a blocked banner naming the pipelines", async () => {
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/log": () =>
          json(
            logStatus({
              bytes: 3 * 1024 * 1024,
              physical_bytes: 5 * 1024 * 1024,
              entries: 12_345,
              oldest_age_secs: 7500,
              blocked: {
                pipelines: ["orders", "billing"],
                reasons: ["max_bytes"],
              },
            })
          ),
      },
    });
    const card = within(await main().findByRole("region", { name: "Log" }));
    expect(card.getByText(SIZE).nextElementSibling).toHaveTextContent("3 MiB");
    expect(card.getByText("5 MiB in the system DB")).toBeInTheDocument();
    expect(card.getByText(ENTRIES).nextElementSibling).toHaveTextContent(
      "12,345"
    );
    expect(card.getByText(OLDEST).nextElementSibling).toHaveTextContent(
      "2 h 5 min"
    );
    const banner = card.getByRole("alert");
    expect(banner).toHaveTextContent("orders, billing");
    expect(banner).toHaveTextContent("max_bytes");
  });

  it("shows no banner and no orphans when nothing is wrong", async () => {
    await renderApp({ me: operator });
    const card = within(await main().findByRole("region", { name: "Log" }));
    expect(card.queryByRole("alert")).toBeNull();
    expect(card.queryByText(ORPHANS)).toBeNull();
    expect(card.getByText(OLDEST).nextElementSibling).toHaveTextContent("—");
  });

  it("lists orphaned groups with what they hold and when they will be forgotten", async () => {
    const soon = new Date(
      Date.now() + (3 * 3600 + 30 * 60 + 30) * 1000
    ).toISOString();
    await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/log": () =>
          json(
            logStatus({
              orphans: [
                {
                  group: "pipeline:old",
                  first_seen: "2026-11-29T10:00:00Z",
                  forget_at: soon,
                  entries: 40,
                  bytes: 2048,
                },
                {
                  group: "pipeline:kept",
                  first_seen: "2026-11-29T10:00:00Z",
                  forget_at: null,
                  entries: 1,
                  bytes: 10,
                },
              ],
            })
          ),
      },
    });
    const table = within(await main().findByRole("table", { name: ORPHANS }));
    const old = within(
      table.getByText("pipeline:old").closest("tr") as HTMLElement
    );
    expect(old.getByText("40 entries, 2 KiB")).toBeInTheDocument();
    expect(old.getByText("in 3 h 30 min")).toBeInTheDocument();
    const kept = within(
      table.getByText("pipeline:kept").closest("tr") as HTMLElement
    );
    expect(kept.getByText("never")).toBeInTheDocument();
  });
});
