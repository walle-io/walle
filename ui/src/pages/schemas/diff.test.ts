import { describe, expect, it } from "vitest";
import type { components } from "../../api/schema.gen";
import { columnDiff } from "./diff";

type ColumnView = components["schemas"]["ColumnView"];

function col(name: string, over: Partial<ColumnView> = {}): ColumnView {
  return {
    name,
    type_name: "text",
    nullable: false,
    primary_key: false,
    ...over,
  };
}

describe("columnDiff", () => {
  it("detects added, removed and type or nullability changes, and is empty for identical lists", () => {
    const id = col("id", { type_name: "int4", primary_key: true });
    const note = col("note", { nullable: true });
    const gone = col("legacy");
    const prev = [id, note, gone, col("amount", { type_name: "int4" })];
    const next = [
      id,
      col("note", { nullable: false }),
      col("amount", { type_name: "int8" }),
      col("email"),
    ];
    const d = columnDiff(prev, next);
    expect(d.added.map((c) => c.name)).toEqual(["email"]);
    expect(d.removed.map((c) => c.name)).toEqual(["legacy"]);
    expect(d.changed.map((c) => c.name)).toEqual(["note", "amount"]);
    expect(d.changed[0]?.from.nullable).toBe(true);
    expect(d.changed[0]?.to.nullable).toBe(false);
    expect(d.changed[1]?.from.type_name).toBe("int4");
    expect(d.changed[1]?.to.type_name).toBe("int8");

    const same = columnDiff([id, note], [col("note", { nullable: true }), id]);
    expect(same).toEqual({ added: [], removed: [], changed: [] });
  });

  it("treats a key change as a change and matches by name, not position", () => {
    const d = columnDiff(
      [col("a"), col("b")],
      [col("b"), col("a", { primary_key: true })]
    );
    expect(d.added).toEqual([]);
    expect(d.removed).toEqual([]);
    expect(d.changed.map((c) => c.name)).toEqual(["a"]);
  });

  it("handles empty lists", () => {
    expect(columnDiff([], [col("a")]).added).toHaveLength(1);
    expect(columnDiff([col("a")], []).removed).toHaveLength(1);
    expect(columnDiff([], [])).toEqual({ added: [], removed: [], changed: [] });
  });
});
