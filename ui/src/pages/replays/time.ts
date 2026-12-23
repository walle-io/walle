/** One instant a local wall time stands for: what is sent, what it is in UTC, and its offset. */
export interface Instant {
  /** UTC offset, e.g. `+02:00`. */
  offset: string;
  /** The wall time with the offset, as the API takes it. */
  rfc3339: string;
  utc: string;
}

/** The value of a `datetime-local` input, with or without seconds. */
const LOCAL =
  /^(?<date>\d{4}-\d\d-\d\d)T(?<minutes>\d\d:\d\d)(?<seconds>:\d\d)?$/u;
const DAY_MS = 86_400_000;

const pad = (n: number) => String(n).padStart(2, "0");

/** The offset of the browser's zone at `at`, in minutes east of UTC. */
const offsetAt = (at: number) => -new Date(at).getTimezoneOffset();

function offsetText(minutes: number): string {
  const abs = Math.abs(minutes);
  return `${minutes < 0 ? "-" : "+"}${pad(Math.floor(abs / 60))}:${pad(abs % 60)}`;
}

/** The wall time `at` shows in the browser's zone, as if it were UTC. */
const wallAt = (at: number) => at + offsetAt(at) * 60_000;

/**
 * The instants `local` (a `datetime-local` value) names in the browser's zone, earlier first:
 * one as a rule, none for a time the clocks skip (or no time at all), two for one they repeat.
 */
export function resolveLocal(local: string): Instant[] {
  const parts = LOCAL.exec(local)?.groups;
  if (!parts) {
    return [];
  }
  const text = `${parts.date}T${parts.minutes}${parts.seconds ?? ":00"}`;
  const wall = Date.parse(`${text}Z`);
  // `Date.parse` rolls 30 February over to March.
  if (Number.isNaN(wall) || !new Date(wall).toISOString().startsWith(text)) {
    return [];
  }
  // A day each side covers every offset the zone can have around this time.
  const offsets = new Set([
    offsetAt(wall - DAY_MS),
    offsetAt(wall),
    offsetAt(wall + DAY_MS),
  ]);
  return [...offsets]
    .map((offset) => ({ offset, at: wall - offset * 60_000 }))
    .filter(({ at }) => wallAt(at) === wall)
    .sort((a, b) => a.at - b.at)
    .map(({ offset, at }) => ({
      offset: offsetText(offset),
      rfc3339: `${text}${offsetText(offset)}`,
      utc: new Date(at).toISOString().replace(".000Z", "Z"),
    }));
}

/** The browser's zone and its offset now, e.g. `Europe/Berlin (UTC+01:00 now)`. */
export function zoneLabel(): string {
  const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
  return `${zone} (UTC${offsetText(offsetAt(Date.now()))} now)`;
}
