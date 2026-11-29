import { screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../api/schema.gen";
import { json, operator, source } from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

type SchemaVersionView = components["schemas"]["SchemaVersionView"];
type ColumnView = components["schemas"]["ColumnView"];

const ORDERS_HEADING = /^public\.orders$/u;
const USERS_HEADING = /^public\.users$/u;
const VERSION = /^version \d/iu;
const TABLE = /^table$/iu;
const ADDED = /added/iu;
const REMOVED = /removed/iu;
const CHANGED = /changed/iu;
const NO_SCHEMAS = /no schema versions/iu;

const c = (name: string, over: Partial<ColumnView> = {}): ColumnView => ({
  name,
  type_name: "text",
  nullable: false,
  primary_key: false,
  ...over,
});

function version(
  table: string,
  v: number,
  columns: ColumnView[]
): SchemaVersionView {
  return {
    namespace: "public",
    table,
    version: v,
    columns,
    first_position: `0/${v}A0:0`,
    last_position: `0/${v}B0:0`,
  };
}

const ALL = [
  version("orders", 1, [c("id", { type_name: "int4", primary_key: true })]),
  version("orders", 2, [
    c("id", { type_name: "int8", primary_key: true }),
    c("note", { nullable: true }),
  ]),
  version("users", 1, [c("id", { type_name: "int4", primary_key: true })]),
];

const main = () => within(screen.getByRole("main"));

function open(query = "", all = ALL) {
  const seen: string[] = [];
  return {
    seen,
    ready: renderApp({
      path: `/sources/main/schemas${query}`,
      me: operator,
      routes: {
        "GET /api/v1/sources/main/schemas": (req) => {
          seen.push(new URL(req.url).search);
          return json(all);
        },
      },
    }),
  };
}

describe("schemas page", () => {
  it("groups versions by table, newest first, with a diff against the previous version", async () => {
    await open().ready;
    const orders = (
      await main().findByRole("heading", { name: ORDERS_HEADING })
    ).closest("section") as HTMLElement;
    const versions = within(orders).getAllByRole("heading", { name: VERSION });
    expect(versions.map((h) => h.textContent)).toEqual([
      expect.stringContaining("Version 2"),
      expect.stringContaining("Version 1"),
    ]);
    const v2 = versions[0]?.closest("article") as HTMLElement;
    expect(within(v2).getByText("0/2A0:0")).toBeInTheDocument();
    expect(within(v2).getByText(ADDED)).toBeInTheDocument();
    expect(within(v2).getByText("note")).toBeInTheDocument();
    expect(within(v2).getByText(CHANGED)).toBeInTheDocument();
    expect(within(v2).getByText("int4")).toBeInTheDocument();
    expect(within(v2).getByText("int8")).toBeInTheDocument();
    expect(within(v2).queryByText(REMOVED)).not.toBeInTheDocument();
    expect(
      main().getByRole("heading", { name: USERS_HEADING })
    ).toBeInTheDocument();
  });

  it("table filter narrows through ?table=", async () => {
    const { ready, seen } = open();
    const { router, user } = await ready;
    await user.selectOptions(await main().findByLabelText(TABLE), [
      "public.users",
    ]);
    expect(router.state.location.search).toEqual({ table: "public.users" });
    expect(
      main().queryByRole("heading", { name: ORDERS_HEADING })
    ).not.toBeInTheDocument();
    expect(
      main().getByRole("heading", { name: USERS_HEADING })
    ).toBeInTheDocument();
    expect(seen.every((s) => s === "")).toBe(true);
  });

  it("opens filtered from a ?table= link and shows an empty state", async () => {
    await open("?table=public.orders").ready;
    expect(
      await main().findByRole("heading", { name: ORDERS_HEADING })
    ).toBeInTheDocument();
    expect(
      main().queryByRole("heading", { name: USERS_HEADING })
    ).not.toBeInTheDocument();
    expect(main().getByLabelText(TABLE)).toHaveValue("public.orders");
  });

  it("diffs against the previous version present when numbers skip", async () => {
    await open("", [
      version("orders", 3, [c("id")]),
      version("orders", 5, [c("id"), c("extra")]),
    ]).ready;
    const v5 = (
      await main().findByRole("heading", { name: "Version 5" })
    ).closest("article") as HTMLElement;
    expect(within(v5).getByText(ADDED)).toBeInTheDocument();
    expect(within(v5).getByText("extra")).toBeInTheDocument();
    expect(within(v5).queryByText("id")).not.toBeInTheDocument();
  });

  it("says so when the source has no versions", async () => {
    await open("", []).ready;
    expect(await main().findByText(NO_SCHEMAS)).toBeInTheDocument();
  });

  it("source link from the overview opens this page", async () => {
    const { user } = await renderApp({
      me: operator,
      routes: {
        "GET /api/v1/sources": () => json([source("main")]),
        "GET /api/v1/sources/main/schemas": () => json(ALL),
      },
    });
    await user.click(await main().findByRole("link", { name: "main" }));
    expect(
      await main().findByRole("heading", { name: ORDERS_HEADING })
    ).toBeInTheDocument();
  });
});
