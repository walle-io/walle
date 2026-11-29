/** The longest `return_to` kept; anything longer is dropped. */
export const MAX_RETURN_TO = 2048;

function hasControlOrBackslash(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    // C0 controls (the URL parser strips tab and newlines), DEL, and `\` (read as `/`).
    if (code < 0x20 || code === 0x7f || code === 0x5c) {
      return true;
    }
  }
  return false;
}

/**
 * Where to go after sign-in: `raw` as a path on this origin (`pathname + search + hash`), or `/`
 * for anything else. Rejects other origins, protocol-relative and backslash tricks, control
 * characters, percent-encoded leading slashes and values over 2048 characters.
 */
export function safeReturnTo(raw: unknown): string {
  if (
    typeof raw !== "string" ||
    raw.length > MAX_RETURN_TO ||
    !raw.startsWith("/") ||
    raw.startsWith("//") ||
    hasControlOrBackslash(raw)
  ) {
    return "/";
  }
  const { origin } = window.location;
  let url: URL;
  try {
    url = new URL(raw, origin);
  } catch {
    return "/";
  }
  if (url.origin !== origin) {
    return "/";
  }
  // `/%2F%2Fhost` stays a same-origin path here, but a server or proxy that decodes it would
  // see `//host`; refuse an encoded leading slash or backslash.
  let decoded: string;
  try {
    decoded = decodeURIComponent(url.pathname);
  } catch {
    return "/";
  }
  if (decoded.startsWith("//") || decoded.includes("\\")) {
    return "/";
  }
  return `${url.pathname}${url.search}${url.hash}`;
}
