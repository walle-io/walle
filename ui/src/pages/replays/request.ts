import type { components } from "../../api/schema.gen";
import type { Instant } from "./time";
import { resolveLocal } from "./time";

type StartReplayRequest = components["schemas"]["StartReplayRequest"];
type RangeRequest = components["schemas"]["ReplayRangeRequest"];

export interface RangeRow {
  from: string;
  id: number;
  partition: string;
  to: string;
}

export interface KeyRow {
  id: number;
  values: Record<string, string>;
}

/** Everything the start dialog holds. One object, so that any change is a new one. */
export interface Form {
  asJson: boolean;
  /** Set only by the offer to replay what is left; any other change clears it. */
  fromLogStart: boolean;
  keyJson: string;
  keyRows: KeyRow[];
  /** The table the keys were typed for. */
  keyTable: string;
  mode: "time" | "offsets";
  pipeline: string;
  ranges: RangeRow[];
  rate: string;
  since: string;
  /** The offset chosen for a `since` the clocks show twice. */
  sinceOffset: string;
  /** A table typed but not added to the list yet. */
  tableDraft: string;
  tables: string[];
  target: "own" | "named";
  targetName: string;
  until: string;
  untilOffset: string;
}

export function emptyForm(pipeline: string): Form {
  return {
    asJson: false,
    fromLogStart: false,
    keyJson: "",
    keyRows: [{ id: 0, values: {} }],
    keyTable: "",
    mode: "time",
    pipeline,
    ranges: [{ id: 0, partition: "", from: "", to: "" }],
    rate: "",
    since: "",
    sinceOffset: "",
    tableDraft: "",
    tables: [],
    target: "own",
    targetName: "",
    until: "",
    untilOffset: "",
  };
}

/** A problem with the form, to show before any request. */
class Invalid extends Error {}

const WHOLE = /^\d+$/u;
const MAX_RATE = 2_147_483_647;

/** A whole number a JSON number holds exactly, or `null`. */
function whole(text: string): number | null {
  const n = Number(text);
  return WHOLE.test(text) && Number.isSafeInteger(n) ? n : null;
}

/** The instant of `text`: the chosen one of two, else `since` takes the first and `until` the last. */
export function instant(
  text: string,
  offset: string,
  which: "since" | "until"
): Instant | undefined {
  const all = resolveLocal(text);
  return (
    all.find((i) => i.offset === offset) ??
    (which === "since" ? all[0] : all.at(-1))
  );
}

function timeOf(
  text: string,
  offset: string,
  which: "since" | "until"
): Instant {
  const found = instant(text, offset, which);
  if (!found) {
    throw new Invalid(
      `The ${which} time does not exist in your time zone: the clocks skip it.`
    );
  }
  return found;
}

function timeSelection(form: Form): StartReplayRequest {
  if (form.since === "") {
    throw new Invalid("Enter a start time (since).");
  }
  const since = timeOf(form.since, form.sinceOffset, "since");
  if (form.until === "") {
    return { since: since.rfc3339 };
  }
  const until = timeOf(form.until, form.untilOffset, "until");
  if (Date.parse(until.utc) <= Date.parse(since.utc)) {
    throw new Invalid("Until must be after since.");
  }
  return { since: since.rfc3339, until: until.rfc3339 };
}

function offsetSelection(form: Form): StartReplayRequest {
  const ranges = form.ranges.map((row, i): RangeRequest => {
    const partition = whole(row.partition.trim());
    const from = whole(row.from.trim());
    if (partition === null || from === null) {
      throw new Invalid(
        `Range ${i + 1} needs a partition and a first offset, as whole numbers.`
      );
    }
    if (row.to.trim() === "") {
      return { partition, from };
    }
    const to = whole(row.to.trim());
    if (to === null || to <= from) {
      throw new Invalid(
        `Range ${i + 1}: the end offset must be above the first offset.`
      );
    }
    return { partition, from, to };
  });
  if (ranges.length === 0) {
    throw new Invalid("Add a range: a partition and a first offset.");
  }
  return { ranges };
}

/** Whether any key was entered, in either way of entering them. */
export function hasKeys(form: Form): boolean {
  return form.keyJson.trim() !== "" || hasKeyFields(form);
}

const hasKeyFields = (form: Form) =>
  form.keyRows.some((row) => Object.values(row.values).some((v) => v !== ""));

const isObject = (value: unknown) =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/**
 * The `keys` of the request as JSON text. Typed JSON is checked and then sent as it was typed:
 * parsing it and writing it again would round a large integer. A field's value is sent as a
 * string, which the API reads by the column's type.
 */
function keysJson(form: Form, columns: string[] | null): string | null {
  if (!hasKeys(form)) {
    return null;
  }
  if (form.tables.length !== 1) {
    throw new Invalid(
      "Keys select changes of exactly one table: leave one table in the list, or clear the keys."
    );
  }
  return columns === null || form.asJson
    ? typedKeys(form)
    : fieldKeys(form, columns);
}

/** The keys typed as JSON, checked. */
function typedKeys(form: Form): string | null {
  const text = form.keyJson.trim();
  if (text === "") {
    // Leaving the typed keys out would replay every row of the table.
    if (hasKeyFields(form)) {
      throw new Invalid(
        "Enter the keys as JSON too, or untick the box: the key fields are not sent."
      );
    }
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (cause) {
    throw new Invalid("Keys are not valid JSON.", { cause });
  }
  if (!(Array.isArray(parsed) && parsed.every(isObject))) {
    throw new Invalid(
      'Keys must be a JSON array of objects, such as [{"id": 42}].'
    );
  }
  return parsed.length === 0 ? null : text;
}

function fieldKeys(form: Form, columns: string[]): string | null {
  const keys: Record<string, string>[] = [];
  for (const [i, row] of form.keyRows.entries()) {
    const values = columns.map((c) => row.values[c] ?? "");
    if (values.every((v) => v === "")) {
      continue;
    }
    if (values.includes("")) {
      throw new Invalid(`Key ${i + 1} needs a value for every key column.`);
    }
    keys.push(Object.fromEntries(columns.map((c, n) => [c, values[n] ?? ""])));
  }
  return keys.length === 0 ? null : JSON.stringify(keys);
}

/** The named target and the rate, when given. */
function targetAndRate(form: Form): StartReplayRequest {
  const out: StartReplayRequest = {};
  if (form.target === "named") {
    const name = form.targetName.trim();
    if (name === "") {
      throw new Invalid("Enter the name of the replay target.");
    }
    out.target = name;
  }
  if (form.rate.trim() !== "") {
    const rate = whole(form.rate.trim());
    if (rate === null || rate < 1 || rate > MAX_RATE) {
      throw new Invalid(`Rate is a whole number from 1 to ${MAX_RATE}.`);
    }
    out.rate = rate;
  }
  return out;
}

const KEYS = "__keys__";

/**
 * The start request of `form` as a JSON body, or why there is none. `columns` are the key columns
 * the form has a field for, `null` when keys are typed as JSON.
 */
export function startBody(
  form: Form,
  columns: string[] | null,
  dryRun: boolean
): { body: string } | { problem: string } {
  try {
    const request: Record<string, unknown> = {
      ...(form.mode === "time" ? timeSelection(form) : offsetSelection(form)),
    };
    // Leaving it out would replay every table.
    if (form.tableDraft.trim() !== "") {
      throw new Invalid(
        `${form.tableDraft.trim()} is not added yet: press Add table, or clear the field.`
      );
    }
    if (form.tables.length > 0) {
      request.tables = form.tables;
    }
    const keys = keysJson(form, columns);
    if (keys !== null) {
      request.keys = KEYS;
    }
    Object.assign(request, targetAndRate(form));
    if (form.fromLogStart) {
      request.from_log_start = true;
    }
    if (dryRun) {
      request.dry_run = true;
    }
    const body = JSON.stringify(request);
    return {
      body:
        keys === null
          ? body
          : // A function, so that `$` in a key is not read as a pattern.
            body.replace(`"keys":"${KEYS}"`, () => `"keys":${keys}`),
    };
  } catch (error) {
    if (error instanceof Invalid) {
      return { problem: error.message };
    }
    throw error;
  }
}
