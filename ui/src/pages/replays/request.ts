import type { components } from "../../api/schema.gen";
import type { Instant } from "./time";
import { resolveLocal } from "./time";

type StartReplayRequest = components["schemas"]["StartReplayRequest"];
type RangeRequest = components["schemas"]["ReplayRangeRequest"];
type Column = components["schemas"]["ColumnView"];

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
  /** The key columns the fields were filled under. */
  keyColumns: Column[] | null;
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
  /** A replay target of the pipeline; `""` is its own sink. */
  target: string;
  until: string;
  untilOffset: string;
}

export function emptyForm(pipeline: string): Form {
  return {
    asJson: false,
    fromLogStart: false,
    keyColumns: null,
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
    target: "",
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

/** No key typed, in either way of entering them. */
export const NO_KEYS = {
  asJson: false,
  keyColumns: null,
  keyJson: "",
  keyRows: [{ id: 0, values: {} }],
  keyTable: "",
} satisfies Partial<Form>;

export const hasKeyFields = (form: Form) =>
  form.keyRows.some((row) => Object.values(row.values).some((v) => v !== ""));

/** Whether anything was typed for keys. */
export const hasKeys = (form: Form) =>
  form.keyJson.trim() !== "" || hasKeyFields(form);

/** The key columns of the one table, as the schema history has them now. */
export interface CurrentColumns {
  /** `null` when keys can only be typed as JSON. */
  columns: Column[] | null;
  /** The schema history could not be read, so the columns are not known. */
  failed: boolean;
  loading: boolean;
}

/** Whether the filled fields are still the table's key columns. */
export function sameColumns(typed: Column[], now: Column[] | null): boolean {
  return (
    now !== null &&
    typed.length === now.length &&
    typed.every((c) => now.some((n) => n.name === c.name))
  );
}

const isObject = (value: unknown) =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/** The `keys` of a request as JSON text, and how many there are. */
interface Keys {
  count: number;
  json: string;
}

/**
 * The keys to send, or `null` when nothing was typed for them. Whatever was typed is either sent
 * or refused: leaving it out would replay every row of the table.
 */
function keysOf(form: Form, now: CurrentColumns): Keys | null {
  if (!hasKeys(form)) {
    return null;
  }
  if (form.tables.length !== 1) {
    throw new Invalid(
      "Keys select changes of exactly one table: leave one table in the list, or clear the keys."
    );
  }
  if (form.tables[0] !== form.keyTable) {
    throw new Invalid(
      `The keys were typed for ${form.keyTable}: put it back in the list, or clear the keys.`
    );
  }
  const json = form.keyJson.trim() !== "";
  if (json && hasKeyFields(form)) {
    throw new Invalid(
      "Keys were typed both in the fields and as JSON, and only one is sent: clear the keys and type them once."
    );
  }
  // Without key columns the JSON field is the only one shown, so what is in it is meant.
  if (form.asJson || (json && now.columns === null)) {
    return typedKeys(form);
  }
  if (json) {
    throw new Invalid(
      'Keys were typed as JSON: tick "Enter keys as JSON", or clear the keys.'
    );
  }
  return fieldKeys(form, now);
}

/** The keys typed as JSON: checked, and sent as typed, so that a large integer is not rounded. */
function typedKeys(form: Form): Keys {
  const text = form.keyJson.trim();
  if (text === "") {
    throw new Invalid(
      "Enter the keys as JSON too, or untick the box: the key fields are not sent."
    );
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
  if (parsed.length === 0) {
    throw new Invalid(
      "An empty list selects no key: add keys, or clear the keys to replay every key."
    );
  }
  return { count: parsed.length, json: text };
}

/** The keys of the fields. A value is sent as a string, which the API reads by the column's type. */
function fieldKeys(form: Form, now: CurrentColumns): Keys {
  const typed = form.keyColumns ?? [];
  if (now.loading) {
    throw new Invalid(
      `Still reading the key columns of ${form.keyTable}: try again in a moment.`
    );
  }
  if (now.failed) {
    throw new Invalid(
      `The key columns of ${form.keyTable} could not be loaded, so the typed keys cannot be checked: try again later, or clear the keys and type them as JSON.`
    );
  }
  if (!sameColumns(typed, now.columns)) {
    throw new Invalid(
      `The key columns of ${form.keyTable} changed since the keys were typed: clear the keys and type them again.`
    );
  }
  const columns = typed.map((c) => c.name);
  const keys: Record<string, string>[] = [];
  for (const [i, row] of form.keyRows.entries()) {
    const values = columns.map((c) => row.values[c] ?? "");
    if (values.every((v) => v === "")) {
      continue;
    }
    if (values.includes("")) {
      throw new Invalid(
        `Key ${i + 1} needs a value for every key column. An empty or NULL value needs JSON.`
      );
    }
    keys.push(Object.fromEntries(columns.map((c, n) => [c, values[n] ?? ""])));
  }
  return { count: keys.length, json: JSON.stringify(keys) };
}

/** The named target and the rate, when given. */
function targetAndRate(form: Form): StartReplayRequest {
  const out: StartReplayRequest = {};
  if (form.target !== "") {
    out.target = form.target;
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

/** A start request as its JSON body, and what of the selection it holds. */
export interface Built {
  body: string;
  keys: number;
  tables: string[];
}

/** The start request of `form`, or why there is none. */
export function startBody(
  form: Form,
  now: CurrentColumns,
  dryRun: boolean
): Built | { problem: string } {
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
    const keys = keysOf(form, now);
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
            body.replace(`"keys":"${KEYS}"`, () => `"keys":${keys.json}`),
      keys: keys?.count ?? 0,
      tables: form.tables,
    };
  } catch (error) {
    if (error instanceof Invalid) {
      return { problem: error.message };
    }
    throw error;
  }
}

/** Whether the server takes some end of the selection when the replay starts. */
export const openEnd = (form: Form) =>
  form.mode === "time"
    ? form.until === ""
    : form.ranges.some((r) => r.to.trim() === "");
