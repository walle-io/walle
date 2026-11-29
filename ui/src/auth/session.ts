import type { ApiProblem } from "../api/client";
import { CSRF_HEADER, currentCsrfToken, problemFrom } from "../api/client";

export interface AuthOptions {
  methods: string[];
  oidc: { display_name: string } | null;
  proxy_logout_url: string | null;
  token_sign_in: boolean;
  /** Why there is no token form although `tokens` is on: no `api.session`, or turned off. */
  token_sign_in_unavailable: "no_session" | "disabled" | null;
}

/** `raw` as an absolute URL when it is http(s) (relative values resolve against this origin), else null. */
export function safeExternalUrl(raw: unknown): string | null {
  if (typeof raw !== "string" || raw === "") {
    return null;
  }
  try {
    const url = new URL(raw, window.location.origin);
    return url.protocol === "http:" || url.protocol === "https:"
      ? url.href
      : null;
  } catch {
    return null;
  }
}

/** Full-page navigation, behind a seam so tests can observe it. */
export const browser = {
  assign(url: string): void {
    window.location.assign(url);
  },
};

async function problem(response: Response): Promise<ApiProblem> {
  const body: unknown = await response.json().catch(() => undefined);
  const p = problemFrom(body, response);
  p.retryAfter = response.headers.get("retry-after") ?? undefined;
  return p;
}

/** `GET /auth/options`: which sign-in methods this walle offers. */
export async function fetchAuthOptions(): Promise<AuthOptions> {
  const response = await fetch("/auth/options", {
    headers: { Accept: "application/json" },
    credentials: "same-origin",
  });
  if (!response.ok) {
    throw await problem(response);
  }
  return (await response.json()) as AuthOptions;
}

export const authOptionsQuery = {
  queryKey: ["auth-options"],
  queryFn: fetchAuthOptions,
  staleTime: 60_000,
};

/** Where the browser goes to start the OIDC sign-in; `returnTo` must already be safe. */
export function signInUrl(returnTo: string): string {
  return `/auth/login?return_to=${encodeURIComponent(returnTo)}`;
}

/** `POST /auth/token`: exchanges a token for a session cookie. Rejects with `ApiProblem`. */
export async function signInWithToken(token: string): Promise<void> {
  const response = await fetch("/auth/token", {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    credentials: "same-origin",
    body: JSON.stringify({ token }),
  });
  if (!response.ok) {
    throw await problem(response);
  }
}

/**
 * `POST /auth/logout` with the session's CSRF token, then navigates to the answered `redirect`
 * (the provider's end-session URL, or `/signed-out`). A `401` means the session already ended,
 * so it goes to `/signed-out` too.
 */
export async function signOut(): Promise<void> {
  const csrf = currentCsrfToken();
  const response = await fetch("/auth/logout", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json",
      ...(csrf ? { [CSRF_HEADER]: csrf } : {}),
    },
    credentials: "same-origin",
    body: "{}",
  });
  // A 401 means the session already ended (idle timeout, max age): the user is signed out.
  if (response.status === 401) {
    browser.assign("/signed-out");
    return;
  }
  if (!response.ok) {
    throw await problem(response);
  }
  const body = (await response.json().catch(() => undefined)) as
    | { redirect?: unknown }
    | undefined;
  browser.assign(safeExternalUrl(body?.redirect) ?? "/signed-out");
}
