import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiProblem, setAuthHooks } from "../api/client";
import { fetchSamples, REVOKE_AFTER_MS, saveBlob } from "./samples";

const PARAMS = { limit: 5, wait_ms: 0 };

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.useRealTimers();
  setAuthHooks(undefined);
});

function answer(status: number, body: unknown) {
  vi.stubGlobal(
    "fetch",
    vi.fn(
      async () =>
        new Response(JSON.stringify(body), {
          status,
          headers: { "content-type": "application/problem+json" },
        })
    )
  );
}

describe("fetchSamples", () => {
  it("rejects a non-OK answer with its problem", async () => {
    answer(503, { title: "Unavailable", detail: "stuck calls", status: 503 });
    const error = await fetchSamples("orders", PARAMS).catch((e) => e);
    expect(error).toBeInstanceOf(ApiProblem);
    expect(error.status).toBe(503);
    expect(error.message).toBe("Unavailable: stuck calls");
  });

  it("reports a 401 to the app", async () => {
    const onUnauthorized = vi.fn();
    setAuthHooks({ csrfToken: () => "tok", onUnauthorized });
    answer(401, { title: "Unauthorized", status: 401 });
    await expect(fetchSamples("orders", PARAMS)).rejects.toBeInstanceOf(
      ApiProblem
    );
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });
});

describe("saveBlob", () => {
  it("revokes the object URL after a delay, not at once", () => {
    vi.useFakeTimers();
    const revoke = vi.fn();
    URL.createObjectURL = () => "blob:x";
    URL.revokeObjectURL = revoke;
    vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(
      () => undefined
    );
    saveBlob(new Blob(["x"]), "a.jsonl");
    expect(revoke).not.toHaveBeenCalled();
    vi.advanceTimersByTime(REVOKE_AFTER_MS);
    expect(revoke).toHaveBeenCalledWith("blob:x");
  });
});
