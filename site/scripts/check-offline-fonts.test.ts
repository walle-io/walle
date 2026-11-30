import { describe, expect, test } from "bun:test";
import { findRemoteFontHosts } from "./check-offline-fonts";

describe("findRemoteFontHosts", () => {
  test("flags each remote font host", () => {
    const css =
      "@import url(https://fonts.googleapis.com/css2?family=Geist);src:url(https://cdn.jsdelivr.net/x.woff2)";
    expect(findRemoteFontHosts(css)).toEqual([
      "fonts.googleapis",
      "cdn.jsdelivr",
    ]);
  });

  test("accepts bundled fonts", () => {
    expect(
      findRemoteFontHosts(
        "src:url(/walle/_astro/geist-latin-wght-normal.woff2)"
      )
    ).toEqual([]);
  });
});
