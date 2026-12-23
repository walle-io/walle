import type { Client, Middleware } from "openapi-fetch";
import createClient from "openapi-fetch";
import type { components, paths } from "./schema.gen";

export type Paths = paths;
export type TrimmedPartition = components["schemas"]["TrimmedPartition"];

/** An RFC 9457 problem answered by the walle API (or a bare HTTP failure). */
export class ApiProblem extends Error {
  status: number;
  title: string;
  detail?: string;
  requestId?: string;
  /** What kind of refusal it is, where a client has to tell them apart. */
  code?: string;
  /** With `replay_range_trimmed`: the partitions whose entries are gone. */
  partitions?: TrimmedPartition[];
  /** The `Retry-After` header of the answer, when present. */
  retryAfter?: string;

  constructor(init: {
    status: number;
    title: string;
    detail?: string;
    requestId?: string;
    code?: string;
    partitions?: TrimmedPartition[];
  }) {
    super(init.detail ? `${init.title}: ${init.detail}` : init.title);
    this.name = "ApiProblem";
    this.status = init.status;
    this.title = init.title;
    this.detail = init.detail;
    this.requestId = init.requestId;
    this.code = init.code;
    this.partitions = init.partitions;
  }
}

/** What the client needs from the app to sign requests and to react to a lost session. */
export interface AuthHooks {
  /** The CSRF token of the cached session (`me.session.csrf_token`), when there is one. */
  csrfToken: () => string | undefined;
  /** A `401` came from `/api/v1/*`: the session is gone. */
  onUnauthorized: () => void;
}

let hooks: AuthHooks | undefined;

/** Installed once by the router factory, which owns the query cache. */
export function setAuthHooks(next: AuthHooks | undefined): void {
  hooks = next;
}

/** Reports a lost session (a `401`) to the app: it clears the cache and goes to sign-in. */
export function handleUnauthorized(): void {
  hooks?.onUnauthorized();
}

/** The cached session's CSRF token, for requests made outside `api`. */
export function currentCsrfToken(): string | undefined {
  return hooks?.csrfToken();
}

const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);
export const CSRF_HEADER = "x-walle-csrf";

const authMiddleware: Middleware = {
  onRequest({ request }) {
    if (!SAFE_METHODS.has(request.method.toUpperCase())) {
      // The API answers 415 to an unsafe request without a JSON content type, body or not
      // (a cancel has no body, so the client would not set one).
      if (!request.headers.has("Content-Type")) {
        request.headers.set("Content-Type", "application/json");
      }
      const token = currentCsrfToken();
      if (token) {
        request.headers.set(CSRF_HEADER, token);
      }
    }
    return request;
  },
  onResponse({ response }) {
    if (response.status === 401) {
      handleUnauthorized();
    }
    return response;
  },
};

export function createApi(opts: { fetch?: typeof fetch } = {}): Client<Paths> {
  const client = createClient<Paths>({
    baseUrl: "",
    // Late-bound so a fetch stubbed after import still applies.
    fetch: opts.fetch ?? ((req) => globalThis.fetch(req)),
  });
  client.use(authMiddleware);
  return client;
}

export const api = createApi();

/** Builds the `ApiProblem` for a non-2xx `response` whose parsed body is `error`. */
export function problemFrom(error: unknown, response: Response): ApiProblem {
  const body = (
    typeof error === "object" && error !== null ? error : {}
  ) as Record<string, unknown>;
  const text = (v: unknown) => (typeof v === "string" ? v : undefined);
  return new ApiProblem({
    status: typeof body.status === "number" ? body.status : response.status,
    title: text(body.title) ?? (response.statusText || "Request failed"),
    detail: text(body.detail),
    requestId: text(body.request_id),
    code: text(body.code),
    partitions: Array.isArray(body.partitions)
      ? (body.partitions as TrimmedPartition[])
      : undefined,
  });
}

/** Returns `data` of a 2xx answer; throws `ApiProblem` for anything else. */
export function unwrap<T>(r: {
  data?: T;
  error?: unknown;
  response: Response;
}): T {
  if (!r.response.ok) {
    throw problemFrom(r.error, r.response);
  }
  return r.data as T;
}
