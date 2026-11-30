import { describe, expect, test } from "bun:test";
import { findBadRefs } from "./check-base";

describe("findBadRefs", () => {
  test("flags a root-relative href outside the base", () => {
    expect(findBadRefs('<a href="/bad/">x</a>')).toEqual(['href="/bad/"']);
  });

  test("flags src and every srcset candidate outside the base", () => {
    const html =
      '<img src="/img.png" srcset="/walle/a.png 1x, /b.png 2x"><source srcset=\'/c.webp 640w\'>';
    expect(findBadRefs(html)).toEqual([
      'src="/img.png"',
      'srcset="/b.png"',
      'srcset="/c.webp"',
    ]);
  });

  test("accepts links under the base", () => {
    expect(
      findBadRefs(
        '<a href="/walle/guide/">g</a><script src="/walle/_astro/x.js"></script>'
      )
    ).toEqual([]);
  });

  test("ignores anchors, mailto, data, protocol-relative and absolute URLs", () => {
    const html = [
      '<a href="#top">',
      '<a href="mailto:a@example.com">',
      '<img src="data:image/png;base64,AAAA">',
      '<a href="//cdn.example.com/x">',
      '<a href="https://example.com/">',
      '<a href="http://example.com/">',
      '<a href="relative/page/">',
    ].join("");
    expect(findBadRefs(html)).toEqual([]);
  });
});
