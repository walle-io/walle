import { describe, expect, test } from "bun:test";
import { check, extractHeadings } from "./readme-coverage";

describe("extractHeadings", () => {
  test("keys ### headings by their ## parent", () => {
    const md =
      "# walle\n\n## Kafka sink\n\n### Config\n\n## NATS sink\n\n### Config\n";
    expect(extractHeadings(md)).toEqual([
      "Kafka sink",
      "Kafka sink > Config",
      "NATS sink",
      "NATS sink > Config",
    ]);
  });

  test("skips # comment lines inside fenced code", () => {
    const md = [
      "## Running",
      "```bash",
      "# not a heading",
      "## nor this",
      "```",
      "### Stopping",
    ].join("\n");
    expect(extractHeadings(md)).toEqual(["Running", "Running > Stopping"]);
  });

  test("handles tilde, longer and indented fences", () => {
    const md = [
      "## A",
      "~~~",
      "## inside tilde",
      "```",
      "## still inside: a backtick line does not close a tilde fence",
      "~~~",
      "````md",
      "```",
      "## inside: a shorter fence does not close",
      "```",
      "````",
      "- item",
      "",
      "  ```sql",
      "  ## inside an indented fence",
      "  ```",
      "### B",
    ].join("\n");
    expect(extractHeadings(md)).toEqual(["A", "A > B"]);
  });

  test("ignores #, #### and trailing hashes", () => {
    const md = "# Title\n## Two ##\n#### Four\n### Three\n";
    expect(extractHeadings(md)).toEqual(["Two", "Two > Three"]);
  });
});

describe("check", () => {
  const map = {
    A: { pages: ["concepts/a"] },
    "A > B": { pages: ["concepts/a", "operations/b"] },
    C: { pages: [] },
    Gone: { pages: ["x"] },
  };

  test("reports unmapped headings, stale entries and missing pages", () => {
    const report = check(["A", "A > B", "C", "D"], map, (slug) =>
      slug.startsWith("concepts/")
    );
    expect(report.unmapped).toEqual(["D"]);
    expect(report.stale).toEqual(["Gone"]);
    expect([...report.missingPages]).toEqual([["operations/b", ["A > B"]]]);
  });
});
