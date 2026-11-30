const compact = new Intl.NumberFormat("en", { maximumFractionDigits: 1 });

/** A rate or count for a label: up to one decimal, grouped. */
export function formatNumber(value: number): string {
  return compact.format(value);
}

const UNITS = ["B", "KiB", "MiB", "GiB", "TiB"];

/** A byte count in binary units, e.g. `1.5 MiB`. */
export function formatBytes(bytes: number): string {
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < UNITS.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${compact.format(value)} ${UNITS[unit]}`;
}

/** How long before `now` an RFC 3339 instant was, e.g. `12 s ago`, `3 min ago`. */
export function formatAgo(iso: string, now: number = Date.now()): string {
  const seconds = Math.max(0, Math.round((now - Date.parse(iso)) / 1000));
  if (seconds < 60) {
    return `${seconds} s ago`;
  }
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) {
    return `${minutes} min ago`;
  }
  const hours = Math.floor(minutes / 60);
  return hours < 48 ? `${hours} h ago` : `${Math.floor(hours / 24)} d ago`;
}

/** A span of seconds as at most two units, e.g. `45 s`, `3 min`, `2 h 5 min`, `3 d 4 h`. */
export function formatDuration(totalSeconds: number): string {
  const seconds = Math.max(0, Math.round(totalSeconds));
  if (seconds < 60) {
    return `${seconds} s`;
  }
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) {
    return `${minutes} min`;
  }
  const hours = Math.floor(minutes / 60);
  if (hours < 24) {
    const rest = minutes % 60;
    return rest === 0 ? `${hours} h` : `${hours} h ${rest} min`;
  }
  const days = Math.floor(hours / 24);
  const rest = hours % 24;
  return rest === 0 ? `${days} d` : `${days} d ${rest} h`;
}

/** How far from now an RFC 3339 instant is, e.g. `in 2 h`; `now` once it has passed. */
export function formatIn(iso: string, now: number = Date.now()): string {
  const seconds = Math.round((Date.parse(iso) - now) / 1000);
  return seconds <= 0 ? "now" : `in ${formatDuration(seconds)}`;
}
