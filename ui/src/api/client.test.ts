import { afterEach, describe, expect, it, vi } from "vitest";
import { fakeFetch } from "../test/fake-fetch";
import { ApiProblem, createApi, setAuthHooks, unwrap } from "./client";

const json = (body: unknown, status = 200, type = "application/json") =>
  new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": type },
  });

describe("client", () => {
  it("unwrap returns data on 200", async () => {
    const api = createApi({
      fetch: fakeFetch({
        "GET /api/v1/me": () =>
          json({
            subject: "ada",
            kind: "token",
            role: "admin",
            permissions: [],
            groups: [],
          }),
      }),
    });
    const me = unwrap(await api.GET("/api/v1/me"));
    expect(me).toMatchObject({ subject: "ada" });
  });

  it("unwrap throws ApiProblem with status, title, detail and request_id from a problem+json 404", async () => {
    const api = createApi({
      fetch: fakeFetch({
        "GET /api/v1/me": () =>
          json(
            {
              title: "Not Found",
              status: 404,
              detail: "no such thing",
              request_id: "req-1",
            },
            404,
            "application/problem+json"
          ),
      }),
    });
    const result = await api.GET("/api/v1/me");
    let err: unknown;
    try {
      unwrap(result);
    } catch (e) {
      err = e;
    }
    expect(err).toBeInstanceOf(ApiProblem);
    expect(err).toMatchObject({
      status: 404,
      title: "Not Found",
      detail: "no such thing",
      requestId: "req-1",
    });
  });

  it("createApi uses the injected fetch", async () => {
    const handler = vi.fn(() =>
      json({
        subject: "ada",
        kind: "token",
        role: "admin",
        permissions: [],
        groups: [],
      })
    );
    const api = createApi({ fetch: fakeFetch({ "GET /api/v1/me": handler }) });
    await api.GET("/api/v1/me");
    expect(handler).toHaveBeenCalledTimes(1);
  });

  it("unwrap returns undefined on 204", async () => {
    const api = createApi({
      fetch: fakeFetch({
        "GET /api/v1/me": () => new Response(null, { status: 204 }),
      }),
    });
    expect(unwrap(await api.GET("/api/v1/me"))).toBeUndefined();
  });

  it("unwrap falls back to the HTTP status for a non-JSON error body", async () => {
    const api = createApi({
      fetch: fakeFetch({
        "GET /api/v1/me": () =>
          new Response("<html>bad gateway</html>", {
            status: 502,
            statusText: "Bad Gateway",
            headers: { "content-type": "text/html" },
          }),
      }),
    });
    const result = await api.GET("/api/v1/me");
    let err: unknown;
    try {
      unwrap(result);
    } catch (e) {
      err = e;
    }
    expect(err).toBeInstanceOf(ApiProblem);
    expect(err).toMatchObject({ status: 502, title: "Bad Gateway" });
  });
});

describe("auth middleware", () => {
  afterEach(() => setAuthHooks(undefined));

  it("sends x-walle-csrf on unsafe methods only", async () => {
    setAuthHooks({ csrfToken: () => "tok", onUnauthorized: vi.fn() });
    const seen: Record<string, string | null> = {};
    const api = createApi({
      fetch: fakeFetch({
        "GET /api/v1/me": (req) => {
          seen.get = req.headers.get("x-walle-csrf");
          return json({});
        },
        "POST /api/v1/pipelines/orders/pause": (req) => {
          seen.post = req.headers.get("x-walle-csrf");
          return new Response(null, { status: 204 });
        },
      }),
    });
    await api.GET("/api/v1/me");
    await api.POST("/api/v1/pipelines/{pipeline}/pause", {
      params: { path: { pipeline: "orders" } },
      body: {},
    });
    expect(seen).toEqual({ get: null, post: "tok" });
  });

  it("sends a JSON content type on a POST that has no body", async () => {
    let contentType: string | null = null;
    const api = createApi({
      fetch: fakeFetch({
        "POST /api/v1/backfills/bf-1/cancel": (req) => {
          contentType = req.headers.get("content-type");
          return json({});
        },
      }),
    });
    await api.POST("/api/v1/backfills/{id}/cancel", {
      params: { path: { id: "bf-1" } },
    });
    expect(contentType).toBe("application/json");
  });

  it("reports a 401 to the app", async () => {
    const onUnauthorized = vi.fn();
    setAuthHooks({ csrfToken: () => undefined, onUnauthorized });
    const api = createApi({
      fetch: fakeFetch({
        "GET /api/v1/me": () => json({ title: "Unauthorized" }, 401),
      }),
    });
    await api.GET("/api/v1/me");
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });
});
