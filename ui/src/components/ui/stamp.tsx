import { formatAgo } from "./format";

/** How long ago an RFC 3339 instant was, with the instant itself on hover. */
export function Stamp({ iso }: { iso: string }) {
  return (
    <time dateTime={iso} title={iso}>
      {formatAgo(iso)}
    </time>
  );
}
