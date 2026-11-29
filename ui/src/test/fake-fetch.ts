type Handler = (req: Request) => Response | Promise<Response>;

/** A `fetch` that answers from `routes` (keys look like "GET /api/v1/me"); an unknown route rejects. */
export function fakeFetch(routes: Record<string, Handler>): typeof fetch {
  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const req = new Request(input, init);
    const key = `${req.method} ${new URL(req.url).pathname}`;
    const handler = routes[key];
    if (!handler) {
      throw new Error(`fakeFetch: no route for ${key}`);
    }
    return await handler(req);
  }) as typeof fetch;
}
