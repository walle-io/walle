import type { components } from "../../api/schema.gen";

type ColumnView = components["schemas"]["ColumnView"];

export interface ColumnDiff {
  added: ColumnView[];
  changed: { name: string; from: ColumnView; to: ColumnView }[];
  removed: ColumnView[];
}

const same = (a: ColumnView, b: ColumnView) =>
  a.type_name === b.type_name &&
  a.nullable === b.nullable &&
  a.primary_key === b.primary_key;

/** What changed from `prev` to `next`. Columns are matched by name; order does not matter. */
export function columnDiff(prev: ColumnView[], next: ColumnView[]): ColumnDiff {
  const before = new Map(prev.map((c) => [c.name, c]));
  const after = new Map(next.map((c) => [c.name, c]));
  const out: ColumnDiff = { added: [], removed: [], changed: [] };
  for (const to of next) {
    const from = before.get(to.name);
    if (!from) {
      out.added.push(to);
    } else if (!same(from, to)) {
      out.changed.push({ name: to.name, from, to });
    }
  }
  for (const from of prev) {
    if (!after.has(from.name)) {
      out.removed.push(from);
    }
  }
  return out;
}
