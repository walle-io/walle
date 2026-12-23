import { screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../api/schema.gen";
import { json, operator, source } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

type ClusterViewBody = components["schemas"]["ClusterViewBody"];

const UNHELD = /1 unheld/u;
const LEADER = /leader: host-1/u;
const STANDBYS = /1 standby\b/u;
const CLUSTER = /^cluster$/iu;

const lease = (
  name: string,
  over: Partial<ClusterViewBody["leases"][number]> = {}
): ClusterViewBody["leases"][number] => ({
  name,
  kind: "partition",
  source: null,
  pipeline: "orders",
  partition: 0,
  holder: "0192-1",
  hostname: "host-1",
  epoch: 7,
  acquired_at: "2026-11-29T10:00:00Z",
  expires_in_ms: 20_000,
  ...over,
});

const member = (
  scope: string,
  host: string,
  roles: string[]
): ClusterViewBody["members"][number] => ({
  scope,
  instance: `0192-${host}`,
  hostname: host,
  roles,
  joined_at: "2026-11-29T10:00:00Z",
  expires_in_ms: 25_000,
  digest: "deadbeefcafe",
});

const distributed: ClusterViewBody = {
  mode: "distributed",
  members: [
    member("readers", "host-1", ["reader", "worker"]),
    member("workers:orders", "host-1", ["reader", "worker"]),
    member("workers:orders", "host-2", ["worker"]),
  ],
  leases: [
    lease("partition:orders:0"),
    lease("partition:orders:1", { holder: null, hostname: null }),
  ],
};

const main = () => within(screen.getByRole("main"));

describe("cluster card", () => {
  it("renders members and highlights unheld", async () => {
    await renderApp({
      me: operator,
      routes: { "GET /api/v1/cluster": () => json(distributed) },
    });
    const card = within(await main().findByRole("region", { name: CLUSTER }));
    expect(card.getByText("distributed")).toBeInTheDocument();
    expect(
      card.getByText("1 reader member · 2 worker members")
    ).toBeInTheDocument();
    expect(card.getByRole("alert")).toHaveTextContent(UNHELD);
    expect(card.getByRole("alert")).toHaveTextContent("partition:orders:1");
    const leases = within(card.getByRole("table", { name: "Leases" }));
    const held = leases
      .getByText("partition:orders:0")
      .closest("tr") as HTMLElement;
    expect(within(held).getByText("host-1")).toBeInTheDocument();
    expect(within(held).getByText("7")).toBeInTheDocument();
    const free = leases
      .getByText("partition:orders:1")
      .closest("tr") as HTMLElement;
    expect(within(free).getByText("unheld")).toBeInTheDocument();
    expect(free.className).toContain("bg-failing-soft");
    expect(held.className).not.toContain("bg-failing-soft");
    expect(
      within(card.getByRole("table", { name: "Members" })).getAllByText(
        "workers:orders"
      )
    ).toHaveLength(2);
  });

  it("raises no alarm for a replay's unheld lease", async () => {
    const free = { kind: "replay", pipeline: null, partition: null };
    const expired = lease("replay:rp-7-4f2a9c1e", {
      ...free,
      expires_in_ms: -5000,
    });
    const released = lease("replay:rp-8-0a1b2c3d", {
      ...free,
      holder: null,
      hostname: null,
    });
    const cluster = {
      ...distributed,
      leases: [lease("partition:orders:0"), expired, released],
    };
    await renderApp({
      me: operator,
      routes: { "GET /api/v1/cluster": () => json(cluster) },
    });
    const card = within(await main().findByRole("region", { name: CLUSTER }));
    expect(card.queryByRole("alert")).toBeNull();
    const leases = within(card.getByRole("table", { name: "Leases" }));
    for (const { name } of [expired, released]) {
      const row = leases.getByText(name).closest("tr") as HTMLElement;
      expect(within(row).getByText("unheld")).toBeInTheDocument();
      expect(row.className).not.toContain("bg-failing-soft");
    }
  });

  it("single mode hides cluster card", async () => {
    await renderApp({ me: operator });
    await main().findByRole("heading", { name: "Overview" });
    expect(main().queryByRole("region", { name: CLUSTER })).toBeNull();
  });

  it("shows the leader and standby count on the source card", async () => {
    const main1 = source("main");
    main1.leader = {
      instance: "0192-1",
      hostname: "host-1",
      since: new Date(Date.now() - 120_000).toISOString(),
      epoch: 3,
      halted: null,
    };
    main1.standbys = [{ instance: "0192-2", hostname: "host-2" }];
    await renderApp({
      me: operator,
      routes: { "GET /api/v1/sources": () => json([main1]) },
    });
    const card = (await main().findByRole("link", { name: "main" })).closest(
      "section"
    ) as HTMLElement;
    expect(within(card).getByText(LEADER)).toHaveTextContent("2 min ago");
    expect(within(card).getByText(STANDBYS)).toBeInTheDocument();
  });

  it("source card shows no leader line in single mode", async () => {
    await renderApp({
      me: operator,
      routes: { "GET /api/v1/sources": () => json([source("main")]) },
    });
    const card = (await main().findByRole("link", { name: "main" })).closest(
      "section"
    ) as HTMLElement;
    expect(within(card).queryByText(LEADER)).toBeNull();
    expect(within(card).queryByText(STANDBYS)).toBeNull();
  });
});
