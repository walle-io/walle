import { describe, expect, it } from "vitest";
import { parseReplaysSearch } from "./router";

describe("the replays page's search", () => {
  it("keeps a pipeline and a known state, and drops the rest", () => {
    expect(
      parseReplaysSearch({ pipeline: "orders", state: "failed", x: 1 })
    ).toEqual({ pipeline: "orders", state: "failed" });
    expect(parseReplaysSearch({ pipeline: "", state: "lost" })).toEqual({});
    expect(parseReplaysSearch({ pipeline: 3, state: ["failed"] })).toEqual({});
  });
});
