import { describe, expect, it } from "vitest";
import { MAX_RETURN_TO, safeReturnTo } from "./return-to";

describe("safeReturnTo", () => {
  it("keeps a path on this origin with its query and hash", () => {
    expect(safeReturnTo("/pipelines/orders?tab=dlq")).toBe(
      "/pipelines/orders?tab=dlq"
    );
    expect(safeReturnTo("/sources/main/schemas#orders")).toBe(
      "/sources/main/schemas#orders"
    );
  });

  it.each([
    ["a protocol-relative URL", "//evil.example"],
    ["a backslash the browser reads as a slash", "/\\evil.example"],
    ["an absolute URL", "https://evil.example"],
    ["a percent-encoded leading slash", "/%2F%2Fevil.example"],
    ["a tab the URL parser strips", "/\t/evil.example"],
    ["a newline the URL parser strips", "/\n/evil.example"],
    ["a relative path", "pipelines/orders"],
    ["a javascript: URL", "javascript:alert(1)"],
    ["a path over the length cap", `/${"a".repeat(MAX_RETURN_TO)}`],
    ["a malformed escape", "/%E0%A4%A"],
    ["a non-string", 42],
    ["nothing", undefined],
  ])("turns %s into /", (_name, raw) => {
    expect(safeReturnTo(raw)).toBe("/");
  });

  it("keeps a path exactly at the length cap", () => {
    const path = `/${"a".repeat(MAX_RETURN_TO - 1)}`;
    expect(safeReturnTo(path)).toBe(path);
  });
});
