import { screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { json, operator, pipeline, reader } from "../../../test/fixtures";
import { renderApp } from "../../../test/render-app";

const HINT = /set log\.retention\.keep/u;

const main = () => within(screen.getByRole("main"));
const RUN = /^run$/iu;
const DOWNLOAD = /download for pytest/iu;
const TRY_TAB = /^try$/iu;
const TABLE = /^table$/iu;
const OP = /^operation$/iu;
const LIMIT = /^limit$/iu;
const SKIPPED = /2 changes skipped: would_retry/iu;
const NOTHING =
  /^nothing to download: the log holds none of this pipeline's changes/iu;
const SAVE_PARTIAL = /save partial file/iu;
const BUSY = /busy/iu;

const operatorReader = { ...operator, permissions: ["data:read" as const] };

const empty = {
  samples: [],
  from_log: 0,
  waited: 0,
  scanned: 0,
  hint: "set log.retention.keep to keep delivered changes to try against",
};

function open(
  routes: Record<string, (req: Request) => Response | Promise<Response>> = {},
  me = operatorReader
) {
  return renderApp({
    path: "/pipelines/orders?tab=try",
    me,
    routes: {
      "GET /api/v1/pipelines/orders": () => json(pipeline("orders")),
      ...routes,
    },
  });
}

const saved: { blob: Blob; name: string }[] = [];
function stubSave() {
  const blobs = new Map<string, Blob>();
  let n = 0;
  URL.createObjectURL = (b: Blob) => {
    n += 1;
    blobs.set(`blob:${n}`, b);
    return `blob:${n}`;
  };
  URL.revokeObjectURL = () => undefined;
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(
    function click(this: HTMLAnchorElement) {
      saved.push({ blob: blobs.get(this.href) as Blob, name: this.download });
    }
  );
}

afterEach(() => {
  saved.length = 0;
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("try tab", () => {
  it.each([
    ["without data:read", operator],
    ["without the operator role", reader],
  ])("hidden %s", async (_name, me) => {
    await open({}, me);
    const tabs = await main().findByRole("tablist");
    expect(within(tabs).queryByRole("tab", { name: TRY_TAB })).toBeNull();
    expect(main().queryByRole("button", { name: RUN })).toBeNull();
  });

  it("runs a dry run with the form's filters", async () => {
    let body: unknown;
    const { user } = await open({
      "POST /api/v1/pipelines/orders/dry-run": async (req) => {
        body = await req.json();
        return json(empty);
      },
    });
    await user.type(await main().findByLabelText(TABLE), " public.orders ");
    await user.selectOptions(main().getByLabelText(OP), "update");
    await user.clear(main().getByLabelText(LIMIT));
    await user.type(main().getByLabelText(LIMIT), "500");
    await user.click(main().getByRole("button", { name: RUN }));
    expect(await main().findByText(HINT)).toBeTruthy();
    expect(body).toEqual({
      limit: 200,
      table: "public.orders",
      op: "update",
      wait_ms: 10_000,
    });
  });

  it("shows a busy answer as its problem message", async () => {
    const { user } = await open({
      "POST /api/v1/pipelines/orders/dry-run": () =>
        json({ title: "Conflict", detail: "busy: a dry run is running" }, 409),
    });
    await user.click(await main().findByRole("button", { name: RUN }));
    expect((await main().findByRole("alert")).textContent).toMatch(BUSY);
  });

  it("download link carries the filters", async () => {
    stubSave();
    let url = "";
    const { user } = await open({
      "GET /api/v1/pipelines/orders/samples": (req) => {
        ({ url } = req);
        return new Response("{}\n", {
          headers: { "walle-skipped": "0" },
        });
      },
    });
    await user.type(await main().findByLabelText(TABLE), "public.orders");
    await user.selectOptions(main().getByLabelText(OP), "insert");
    await user.click(main().getByRole("button", { name: DOWNLOAD }));
    await waitFor(() => expect(saved).toHaveLength(1));
    const q = new URL(url).searchParams;
    expect(q.get("table")).toBe("public.orders");
    expect(q.get("op")).toBe("insert");
    expect(q.get("limit")).toBe("20");
    expect(q.get("wait_ms")).toBe("10000");
    expect(saved[0]?.name).toBe("orders-samples.jsonl");
  });

  it("saves a partial file only after confirming", async () => {
    stubSave();
    const { user } = await open({
      "GET /api/v1/pipelines/orders/samples": () =>
        new Response("{}\n", {
          headers: {
            "walle-skipped": "2",
            "walle-skipped-reason": "would_retry",
          },
        }),
    });
    await user.click(await main().findByRole("button", { name: DOWNLOAD }));
    expect(await screen.findByText(SKIPPED)).toBeTruthy();
    expect(saved).toHaveLength(0);
    await user.click(screen.getByRole("button", { name: SAVE_PARTIAL }));
    await waitFor(() => expect(saved).toHaveLength(1));
    expect(saved[0]?.name).toBe("orders-samples.jsonl");
  });

  it("saves nothing when the export is empty, and says why", async () => {
    stubSave();
    const { user } = await open({
      "GET /api/v1/pipelines/orders/samples": () =>
        new Response("", {
          headers: {
            "walle-skipped": "0",
            "walle-hint":
              "the log holds none of this pipeline's changes: set `log.retention.keep`",
          },
        }),
    });
    await user.click(await main().findByRole("button", { name: DOWNLOAD }));
    expect((await main().findByRole("status")).textContent).toMatch(NOTHING);
    expect(saved).toHaveLength(0);
    expect(screen.queryByRole("button", { name: SAVE_PARTIAL })).toBeNull();
  });

  it("shows how many changes an empty export skipped, and at which stage", async () => {
    stubSave();
    const { user } = await open({
      "GET /api/v1/pipelines/orders/samples": () =>
        new Response("", {
          headers: {
            "walle-skipped": "3",
            "walle-skipped-reason": "enrich failed",
          },
        }),
    });
    await user.click(await main().findByRole("button", { name: DOWNLOAD }));
    expect((await main().findByRole("status")).textContent).toBe(
      "Nothing to download: 3 changes skipped (enrich failed)"
    );
    expect(saved).toHaveLength(0);
  });

  it.each([
    [503, "Service Unavailable", "stuck calls"],
    [403, "Forbidden", "needs operator"],
  ])(
    "shows a %s answer to the run as its problem",
    async (status, title, detail) => {
      const { user } = await open({
        "POST /api/v1/pipelines/orders/dry-run": () =>
          json({ title, detail, status }, status),
      });
      await user.click(await main().findByRole("button", { name: RUN }));
      expect((await main().findByRole("alert")).textContent).toBe(
        `${title}: ${detail}`
      );
    }
  );

  it("shows a failed download's problem, and only the latest error", async () => {
    let exports = 0;
    const { user } = await open({
      "POST /api/v1/pipelines/orders/dry-run": () =>
        json({ title: "Conflict", detail: "busy", status: 409 }, 409),
      "GET /api/v1/pipelines/orders/samples": () => {
        exports += 1;
        return exports > 1
          ? new Response("{}\n", { headers: { "walle-skipped": "0" } })
          : json({ title: "Unavailable", detail: "stuck", status: 503 }, 503);
      },
    });
    stubSave();
    await user.click(await main().findByRole("button", { name: RUN }));
    expect((await main().findByRole("alert")).textContent).toMatch(BUSY);
    await user.click(main().getByRole("button", { name: DOWNLOAD }));
    await waitFor(() =>
      expect(main().getByRole("alert").textContent).toBe("Unavailable: stuck")
    );
    await user.click(main().getByRole("button", { name: DOWNLOAD }));
    await waitFor(() => expect(saved).toHaveLength(1));
    expect(main().queryByRole("alert")).toBeNull();
  });
});
