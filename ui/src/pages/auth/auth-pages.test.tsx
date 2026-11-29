import { screen, waitFor, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { components } from "../../api/schema.gen";
import { browser, safeExternalUrl } from "../../auth/session";
import {
  anonymous,
  json,
  operator,
  pipeline,
  viewer,
} from "../../test/fixtures";
import { renderApp } from "../../test/render-app";

type Principal = components["schemas"]["Principal"];

const OPTIONS_BOTH = {
  methods: ["oidc", "tokens"],
  oidc: { display_name: "Acme SSO" },
  token_sign_in: true,
  token_sign_in_unavailable: null,
  proxy_logout_url: null,
};
const OPTIONS_OIDC = { ...OPTIONS_BOTH, token_sign_in: false };
const ACME = /Sign in with Acme SSO/u;
const TOKEN_BUTTON = /Sign in with token/u;
const NOT_ACCEPTED = /token not accepted/iu;
const NO_ROLE = /no role in this walle/iu;
const NEEDS_SESSION = /token sign-in needs an api\.session section/iu;
const COOKIE_DROPPED = /browser did not keep the session cookie/iu;
const IDP_UNAVAILABLE = /identity provider cannot be reached/iu;
const SIGN_OUT_FAILED = /could not sign out/iu;
const ACCOUNT = /account menu/iu;

const session: Principal = {
  ...viewer,
  subject: "grace",
  kind: "oidc",
  role: "operator",
  session: {
    csrf_token: "csrf-123",
    expires_at: "2030-01-01T00:00:00Z",
    max_age_at: "2030-01-01T12:00:00Z",
  },
};

afterEach(() => {
  vi.restoreAllMocks();
});

describe("sign-in page", () => {
  it("shows the OIDC button with display_name, and the token form only when token_sign_in", async () => {
    await renderApp({
      path: "/sign-in",
      routes: { "GET /auth/options": () => json(OPTIONS_OIDC) },
    });
    expect(await screen.findByRole("button", { name: ACME })).toBeVisible();
    expect(screen.queryByLabelText("Token")).toBeNull();
  });

  it("shows the token form when token_sign_in is on", async () => {
    await renderApp({
      path: "/sign-in",
      routes: { "GET /auth/options": () => json(OPTIONS_BOTH) },
    });
    expect(await screen.findByLabelText("Token")).toBeVisible();
    expect(screen.getByRole("button", { name: TOKEN_BUTTON })).toBeVisible();
  });

  it("oidc button navigates to /auth/login?return_to=…", async () => {
    const assign = vi
      .spyOn(browser, "assign")
      .mockImplementation(() => undefined);
    const { user } = await renderApp({
      path: "/sign-in?return_to=%2Fpipelines%2Forders%3Ftab%3Ddlq",
      routes: { "GET /auth/options": () => json(OPTIONS_OIDC) },
    });
    await user.click(await screen.findByRole("button", { name: ACME }));
    expect(assign).toHaveBeenCalledWith(
      "/auth/login?return_to=%2Fpipelines%2Forders%3Ftab%3Ddlq"
    );
  });

  it("never sends an unsafe return_to to the provider", async () => {
    const assign = vi
      .spyOn(browser, "assign")
      .mockImplementation(() => undefined);
    const { user } = await renderApp({
      path: "/sign-in?return_to=%2F%2Fevil.example",
      routes: { "GET /auth/options": () => json(OPTIONS_OIDC) },
    });
    await user.click(await screen.findByRole("button", { name: ACME }));
    expect(assign).toHaveBeenCalledWith("/auth/login?return_to=%2F");
  });

  it("token form posts JSON, then loads /me and goes to return_to", async () => {
    let body: unknown;
    let signedIn = false;
    const { user, router } = await renderApp({
      path: "/sign-in?return_to=%2Fbackfills",
      routes: {
        "GET /auth/options": () => json(OPTIONS_BOTH),
        "POST /auth/token": async (req) => {
          expect(req.headers.get("content-type")).toContain("application/json");
          body = await req.json();
          signedIn = true;
          return new Response(null, { status: 204 });
        },
        "GET /api/v1/me": () =>
          signedIn
            ? json(viewer)
            : json({ title: "Unauthorized", status: 401 }, 401),
        "GET /api/v1/backfills": () => json([]),
      },
    });
    await user.type(await screen.findByLabelText("Token"), "s3cret");
    await user.click(screen.getByRole("button", { name: TOKEN_BUTTON }));
    await waitFor(() =>
      expect(router.state.location.pathname).toBe("/backfills")
    );
    expect(body).toEqual({ token: "s3cret" });
  });

  it('a 401 shows "token not accepted" and clears the field', async () => {
    const { user, router } = await renderApp({
      path: "/sign-in",
      routes: {
        "GET /auth/options": () => json(OPTIONS_BOTH),
        "POST /auth/token": () =>
          json({ title: "Unauthorized", status: 401 }, 401),
      },
    });
    const field = await screen.findByLabelText("Token");
    await user.type(field, "wrong");
    await user.click(screen.getByRole("button", { name: TOKEN_BUTTON }));
    expect(await screen.findByText(NOT_ACCEPTED)).toBeVisible();
    expect(screen.getByLabelText("Token")).toHaveValue("");
    expect(router.state.location.pathname).toBe("/sign-in");
  });

  it("tokens without api.session explain why, with no overview loop", async () => {
    await renderApp({
      path: "/sign-in",
      routes: {
        "GET /auth/options": () =>
          json({
            methods: ["tokens"],
            oidc: null,
            token_sign_in: false,
            token_sign_in_unavailable: "no_session",
            proxy_logout_url: null,
          }),
      },
    });
    expect(await screen.findByText(NEEDS_SESSION)).toBeVisible();
    expect(screen.queryByRole("button", { name: "Go to overview" })).toBeNull();
    expect(screen.queryByLabelText("Token")).toBeNull();
  });

  it("a 204 sign-in whose cookie the browser dropped says so, not 'not accepted'", async () => {
    const { user, router } = await renderApp({
      path: "/sign-in",
      routes: {
        "GET /auth/options": () => json(OPTIONS_BOTH),
        "POST /auth/token": () => new Response(null, { status: 204 }),
        "GET /api/v1/me": () =>
          json({ title: "Unauthorized", status: 401 }, 401),
      },
    });
    await user.type(await screen.findByLabelText("Token"), "s3cret");
    await user.click(screen.getByRole("button", { name: TOKEN_BUTTON }));
    expect(await screen.findByText(COOKIE_DROPPED)).toBeVisible();
    expect(screen.queryByText(NOT_ACCEPTED)).toBeNull();
    expect(router.state.location.pathname).toBe("/sign-in");
  });

  it("?error=idp_unavailable says the provider cannot be reached", async () => {
    await renderApp({
      path: "/sign-in?error=idp_unavailable",
      routes: { "GET /auth/options": () => json(OPTIONS_OIDC) },
    });
    expect(await screen.findByText(IDP_UNAVAILABLE)).toBeVisible();
  });

  it("no-role denial from the callback (?error=no_role) shows the D13 message", async () => {
    await renderApp({
      path: "/sign-in?error=no_role",
      routes: { "GET /auth/options": () => json(OPTIONS_OIDC) },
    });
    expect(await screen.findByText(NO_ROLE)).toBeVisible();
    expect(screen.getByRole("button", { name: ACME })).toBeVisible();
  });
});

describe("user menu", () => {
  it("shows subject, role and kind; sign out posts with x-walle-csrf and follows redirect", async () => {
    const assign = vi
      .spyOn(browser, "assign")
      .mockImplementation(() => undefined);
    let csrf: string | null = null;
    let type: string | null = null;
    const { user } = await renderApp({
      me: session,
      routes: {
        "POST /auth/logout": (req) => {
          csrf = req.headers.get("x-walle-csrf");
          type = req.headers.get("content-type");
          return json({ redirect: "https://idp.example/logout?x=1" });
        },
      },
    });
    await user.click(screen.getByRole("button", { name: ACCOUNT }));
    const panel = screen.getByRole("region", { name: "Account" });
    expect(within(panel).getByText("grace")).toBeVisible();
    expect(within(panel).getByText("operator")).toBeVisible();
    expect(within(panel).getByText("oidc")).toBeVisible();
    await user.click(within(panel).getByRole("button", { name: "Sign out" }));
    await waitFor(() =>
      expect(assign).toHaveBeenCalledWith("https://idp.example/logout?x=1")
    );
    expect(csrf).toBe("csrf-123");
    expect(type).toContain("application/json");
  });

  it("a 401 from logout (session already idle-expired) counts as signed out", async () => {
    const assign = vi
      .spyOn(browser, "assign")
      .mockImplementation(() => undefined);
    const { user, queryClient } = await renderApp({
      me: session,
      routes: {
        "POST /auth/logout": () =>
          json({ title: "Unauthorized", status: 401 }, 401),
      },
    });
    await user.click(screen.getByRole("button", { name: ACCOUNT }));
    await user.click(screen.getByRole("button", { name: "Sign out" }));
    await waitFor(() => expect(assign).toHaveBeenCalledWith("/signed-out"));
    expect(queryClient.getQueryData(["me"])).toBeUndefined();
    expect(screen.queryByText(SIGN_OUT_FAILED)).toBeNull();
  });

  it("a javascript: logout redirect falls back to /signed-out", async () => {
    const assign = vi
      .spyOn(browser, "assign")
      .mockImplementation(() => undefined);
    const { user } = await renderApp({
      me: session,
      routes: {
        "POST /auth/logout": () => json({ redirect: "javascript:alert(1)" }),
      },
    });
    await user.click(screen.getByRole("button", { name: ACCOUNT }));
    await user.click(screen.getByRole("button", { name: "Sign out" }));
    await waitFor(() => expect(assign).toHaveBeenCalledWith("/signed-out"));
  });

  it("a non-http proxy_logout_url is not rendered as a link", async () => {
    const { user, queryClient } = await renderApp({
      me: operator,
      routes: {
        "GET /auth/options": () =>
          json({
            methods: ["proxy"],
            oidc: null,
            token_sign_in: false,
            proxy_logout_url: "javascript:alert(1)",
          }),
      },
    });
    await user.click(screen.getByRole("button", { name: ACCOUNT }));
    await screen.findByRole("region", { name: "Account" });
    // The options must have been loaded, or the absence below proves nothing.
    await waitFor(() =>
      expect(queryClient.getQueryState(["auth-options"])?.status).toBe(
        "success"
      )
    );
    expect(screen.queryByRole("link", { name: "Sign out" })).toBeNull();
  });

  it("proxy mode shows the proxy_logout_url link", async () => {
    const { user } = await renderApp({
      me: operator,
      routes: {
        "GET /auth/options": () =>
          json({
            methods: ["proxy"],
            oidc: null,
            token_sign_in: false,
            proxy_logout_url: "https://proxy.example/oauth2/sign_out",
          }),
      },
    });
    await user.click(screen.getByRole("button", { name: ACCOUNT }));
    const link = await screen.findByRole("link", { name: "Sign out" });
    expect(link).toHaveAttribute(
      "href",
      "https://proxy.example/oauth2/sign_out"
    );
  });

  it("proxy mode without a proxy_logout_url has no sign-out", async () => {
    const { user } = await renderApp({
      me: operator,
      routes: {
        "GET /auth/options": () =>
          json({
            methods: ["proxy"],
            oidc: null,
            token_sign_in: false,
            proxy_logout_url: null,
          }),
      },
    });
    await user.click(screen.getByRole("button", { name: ACCOUNT }));
    expect(screen.queryByText("Sign out")).toBeNull();
  });

  it("none mode shows no sign-out", async () => {
    await renderApp({ me: anonymous });
    expect(screen.getByText("local access (no auth)")).toBeVisible();
    expect(screen.queryByRole("button", { name: ACCOUNT })).toBeNull();
    expect(screen.queryByText("Sign out")).toBeNull();
  });
});

describe("401 handling", () => {
  it("401 mid-session redirects to sign-in with return_to", async () => {
    let calls = 0;
    const { router } = await renderApp({
      path: "/pipelines/orders",
      me: viewer,
      routes: {
        "GET /auth/options": () => json(OPTIONS_OIDC),
        "GET /api/v1/pipelines/orders": () => {
          calls += 1;
          return json({ title: "Unauthorized", status: 401 }, 401);
        },
        "GET /api/v1/pipelines": () => json([pipeline("orders")]),
      },
    });
    await waitFor(() =>
      expect(router.state.location.pathname).toBe("/sign-in")
    );
    expect(router.state.location.search).toMatchObject({
      return_to: "/pipelines/orders",
    });
    expect(calls).toBeGreaterThan(0);
  });

  it("a 401 on /me while on /sign-in does not redirect again", async () => {
    const { router } = await renderApp({
      path: "/sign-in?return_to=%2Fbackfills",
      routes: { "GET /auth/options": () => json(OPTIONS_OIDC) },
    });
    await screen.findByRole("button", { name: ACME });
    const { api } = await import("../../api/client");
    const r = await api.GET("/api/v1/me");
    expect(r.response.status).toBe(401);
    expect(router.state.location.pathname).toBe("/sign-in");
    expect(router.state.location.search).toMatchObject({
      return_to: "/backfills",
    });
  });
});

describe("signed-out page", () => {
  it("offers to sign in again", async () => {
    await renderApp({ path: "/signed-out" });
    expect(
      await screen.findByRole("link", { name: "Sign in again" })
    ).toHaveAttribute("href", "/sign-in");
  });
});

describe("safeExternalUrl", () => {
  const { origin } = window.location;
  it.each([
    ["JaVaScRiPt:alert(1)", null],
    [" javascript:alert(1)", null],
    ["\tjavascript:alert(1)", null],
    ["data:text/html,hi", null],
    ["http://[", null],
    ["", null],
    [undefined, null],
    ["/signed-out", `${origin}/signed-out`],
    ["https://idp.example/logout", "https://idp.example/logout"],
  ])("%j -> %j", (raw, want) => {
    expect(safeExternalUrl(raw)).toBe(want);
  });
});
