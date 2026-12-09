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

  test("ignores Scalar's CDN default, which is not a font load", () => {
    expect(
      findRemoteFontHosts(
        "cdn:D({default:`https://cdn.jsdelivr.net/npm/@scalar/api-reference`})"
      )
    ).toEqual([]);
  });

  test("still flags other jsdelivr URLs in the same text", () => {
    expect(
      findRemoteFontHosts(
        "`https://cdn.jsdelivr.net/npm/@scalar/api-reference` url(https://cdn.jsdelivr.net/f.woff2)"
      )
    ).toEqual(["cdn.jsdelivr"]);
  });
});
