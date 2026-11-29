import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { JsonView, tokenize } from "./json-view";

describe("JsonView", () => {
  it("renders the value pretty-printed in a named, focusable region", () => {
    render(
      <JsonView
        label="Change payload"
        value={{ id: 7, name: "ada", ok: true }}
      />
    );
    const region = screen.getByRole("region", { name: "Change payload" });
    expect(region).toHaveAttribute("tabindex", "0");
    expect(region.textContent).toBe(
      '{\n  "id": 7,\n  "name": "ada",\n  "ok": true\n}'
    );
  });

  it("colours keys, strings, numbers and literals", () => {
    expect(
      tokenize('{"a": "x", "b": -1.5e3, "c": null}').filter(
        (t) => t.kind !== "punct"
      )
    ).toEqual([
      { kind: "key", text: '"a"' },
      { kind: "string", text: '"x"' },
      { kind: "key", text: '"b"' },
      { kind: "number", text: "-1.5e3" },
      { kind: "key", text: '"c"' },
      { kind: "literal", text: "null" },
    ]);
  });

  it("shows markup in values as text", () => {
    render(
      <JsonView label="Row" value={{ html: "<img src=x onerror=alert(1)>" }} />
    );
    expect(document.querySelector("img")).toBeNull();
    expect(
      screen.getByText('"<img src=x onerror=alert(1)>"')
    ).toBeInTheDocument();
  });
});
