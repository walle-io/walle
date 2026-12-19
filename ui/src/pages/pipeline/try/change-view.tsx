import type { ReactNode } from "react";
import { Badge } from "../../../components/ui/badge";

/** How one column value reads: plain text, or a sentinel that is not an ordinary string. */
export interface Shown {
  kind: "text" | "sentinel" | "empty";
  text: string;
}

const MAX_VALUE = 80;
const MICROS_PER_DAY = 86_400_000_000;
const MICROS_PER_SECOND = 1_000_000;
const MS_PER_DAY = 86_400_000;
const MICROS_PER_MS = 1000;
const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3600;
const PAD2 = 2;
const PAD6 = 6;
const MILLIS_SUFFIX = /\.\d{3}Z$/u;

const text = (t: string): Shown => ({ kind: "text", text: t });
const sentinel = (t: string): Shown => ({ kind: "sentinel", text: t });

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** A column value in the tagged payload form `{"t": ..., "v": ...}`. */
export function isTagged(v: unknown): v is { t: string; v?: unknown } {
  return isRecord(v) && typeof v.t === "string";
}

function infinity(v: unknown): Shown | undefined {
  if (v === "Infinity" || v === "infinity") {
    return sentinel("INFINITY");
  }
  if (v === "-Infinity" || v === "-infinity") {
    return sentinel("-INFINITY");
  }
  return undefined;
}

function clock(micros: number): string {
  const whole = Math.floor(micros / MICROS_PER_SECOND);
  const frac = micros % MICROS_PER_SECOND;
  const h = Math.floor(whole / SECONDS_PER_HOUR);
  const m = Math.floor((whole % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE);
  const s = whole % SECONDS_PER_MINUTE;
  const hms = [h, m, s].map((n) => String(n).padStart(PAD2, "0")).join(":");
  return frac === 0 ? hms : `${hms}.${String(frac).padStart(PAD6, "0")}`;
}

function offset(secs: number): string {
  const sign = secs < 0 ? "-" : "+";
  const abs = Math.abs(secs);
  const h = Math.floor(abs / SECONDS_PER_HOUR);
  const m = Math.floor((abs % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE);
  return `${sign}${String(h).padStart(PAD2, "0")}:${String(m).padStart(PAD2, "0")}`;
}

function timestamp(v: unknown, zone: boolean): Shown {
  const inf = infinity(v);
  if (inf) {
    return inf;
  }
  if (typeof v !== "number") {
    return text(JSON.stringify(v));
  }
  const when = new Date(Math.floor(v / MICROS_PER_MS));
  if (Number.isNaN(when.getTime())) {
    return text(String(v));
  }
  const micros =
    ((v % MICROS_PER_SECOND) + MICROS_PER_SECOND) % MICROS_PER_SECOND;
  const iso = when.toISOString().replace(MILLIS_SUFFIX, "");
  const frac = micros === 0 ? "" : `.${String(micros).padStart(PAD6, "0")}`;
  return text(`${iso.replace("T", " ")}${frac}${zone ? "Z" : ""}`);
}

function date(v: unknown): Shown {
  const inf = infinity(v);
  if (inf) {
    return inf;
  }
  if (typeof v !== "number") {
    return text(JSON.stringify(v));
  }
  const d = new Date(v * MS_PER_DAY);
  return Number.isNaN(d.getTime())
    ? text(String(v))
    : text(d.toISOString().slice(0, 10));
}

function timeTz(v: unknown): Shown {
  if (!isRecord(v) || typeof v.micros !== "number") {
    return text(JSON.stringify(v));
  }
  const off = typeof v.offset_secs === "number" ? offset(v.offset_secs) : "";
  return v.micros === MICROS_PER_DAY
    ? sentinel(`END_OF_DAY${off}`)
    : text(`${clock(v.micros)}${off}`);
}

function array(v: unknown): Shown {
  if (!Array.isArray(v)) {
    return text(JSON.stringify(v));
  }
  const items = v.map((e) =>
    isTagged(e) ? showValue(e).text : JSON.stringify(e)
  );
  return text(`[${items.join(", ")}]`);
}

/** `{"t": "int", "v": 1}` and the other tagged kinds, as the text and sentinel a row shows. */
export function showValue(col: { t: string; v?: unknown }): Shown {
  const { t, v } = col;
  switch (t) {
    case "null":
      return sentinel("NULL");
    case "bool":
      return text(String(v));
    case "int":
      return text(String(v));
    case "float":
    case "decimal": {
      if (v === "NaN") {
        return sentinel("NaN");
      }
      return infinity(v) ?? text(String(v));
    }
    case "text":
      return typeof v === "string" && v === ""
        ? { kind: "empty", text: "empty string" }
        : text(String(v));
    case "bytes":
    case "uuid":
      return text(String(v));
    case "json":
      return v === null ? sentinel("JSON_NULL") : text(JSON.stringify(v));
    case "timestamp":
      return timestamp(v, false);
    case "timestamp_tz":
      return timestamp(v, true);
    case "date":
      return date(v);
    case "time":
      return v === MICROS_PER_DAY
        ? sentinel("END_OF_DAY")
        : text(typeof v === "number" ? clock(v) : JSON.stringify(v));
    case "time_tz":
      return timeTz(v);
    case "array":
      return array(v);
    default:
      return text(JSON.stringify(v));
  }
}

function Value({ shown }: { shown: Shown }) {
  const full = shown.text;
  if (shown.kind !== "text") {
    const label = shown.kind === "empty" ? "empty" : full;
    return (
      <Badge className="font-mono" tone="neutral">
        {label}
      </Badge>
    );
  }
  const cut = full.length > MAX_VALUE;
  const visible = cut ? `${full.slice(0, MAX_VALUE)}…` : full;
  return (
    <span
      className="block max-w-prose truncate font-mono"
      title={cut ? full : undefined}
    >
      {visible}
    </span>
  );
}

function Rows({
  columns,
}: {
  columns: [string, { t: string; v?: unknown }][];
}) {
  return (
    <table className="w-max max-w-full text-sm">
      <tbody>
        {columns.map(([name, col]) => (
          <tr key={name}>
            <th
              className="py-0.5 pr-4 text-left align-baseline font-medium"
              scope="row"
            >
              {name}
            </th>
            <td className="py-0.5 pr-4 align-baseline">
              <Value shown={showValue(col)} />
            </td>
            <td className="text-muted py-0.5 align-baseline font-mono">
              {col.t}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Group({ name, value }: { name: string; value: ReactNode }) {
  return (
    <div className="flex flex-col gap-0.5">
      <span className="text-muted text-xs tracking-wide uppercase">{name}</span>
      {value}
    </div>
  );
}

/**
 * A change as one line per column (name, value, type). Anything that is not a map of tagged column
 * values (the op, the table, a key list) shows as plain text; React text nodes only.
 */
export function ChangeView({
  value,
  label,
}: {
  value: unknown;
  label: string;
}) {
  if (!isRecord(value)) {
    return (
      <section aria-label={label} className="font-mono text-sm">
        {JSON.stringify(value)}
      </section>
    );
  }
  const meta: [string, unknown][] = [];
  const groups: [string, [string, { t: string; v?: unknown }][]][] = [];
  for (const [k, v] of Object.entries(value)) {
    if (
      isRecord(v) &&
      !isTagged(v) &&
      Object.keys(v).length > 0 &&
      Object.values(v).every(isTagged)
    ) {
      groups.push([
        k,
        Object.entries(v) as [string, { t: string; v?: unknown }][],
      ]);
    } else if (v !== null) {
      // A null envelope field (no `before` on an insert) says nothing; Raw JSON still shows it.
      meta.push([k, v]);
    }
  }
  return (
    <section
      aria-label={label}
      className="border-line bg-sunken flex max-h-96 flex-col gap-2 overflow-auto rounded-md border p-3"
      // biome-ignore lint/a11y/noNoninteractiveTabindex: a scrollable region must be reachable by keyboard
      tabIndex={0}
    >
      {groups.map(([k, cols]) => (
        <Group key={k} name={k} value={<Rows columns={cols} />} />
      ))}
      {meta.length > 0 ? (
        <Group
          name="Metadata"
          value={
            <table className="text-muted w-max max-w-full text-xs">
              <tbody>
                {meta.map(([k, v]) => (
                  <tr key={k}>
                    <th
                      className="py-0.5 pr-4 text-left align-baseline font-medium"
                      scope="row"
                    >
                      {k}
                    </th>
                    <td className="py-0.5 align-baseline">
                      <Value
                        shown={text(
                          typeof v === "string" ? v : JSON.stringify(v)
                        )}
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          }
        />
      ) : null}
    </section>
  );
}
