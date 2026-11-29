import { useCallback, useState } from "react";
import { Badge } from "../../../components/ui/badge";
import { Button } from "../../../components/ui/button";
import { JsonView } from "../../../components/ui/json-view";
import type { TailEvent } from "../../../lib/sse";

export interface TailItem {
  event: TailEvent;
  key: number;
}

function opOf(data: unknown): string | undefined {
  if (typeof data === "object" && data !== null && "op" in data) {
    const { op } = data as { op: unknown };
    return typeof op === "string" ? op : undefined;
  }
}

function ChangeRow({ id, data }: { id: string; data: unknown }) {
  const [open, setOpen] = useState(false);
  const op = opOf(data);
  const toggle = useCallback(() => setOpen((v) => !v), []);
  return (
    <>
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-mono text-sm">{id}</span>
        {op ? <Badge>{op}</Badge> : null}
        <Button aria-expanded={open} onClick={toggle} size="sm" variant="ghost">
          {open ? "Hide payload" : "Show payload"}
        </Button>
      </div>
      {open ? (
        <JsonView
          className="mt-2"
          label={`Change ${id} payload`}
          value={data}
        />
      ) : null}
    </>
  );
}

function Row({ event }: { event: TailEvent }) {
  switch (event.type) {
    case "change":
      return <ChangeRow data={event.data} id={event.id} />;
    case "lagged":
      return (
        <p className="text-lagging text-sm font-medium">
          Fell behind: up to {event.dropped} changes were skipped.
        </p>
      );
    case "end":
      return (
        <p className="text-muted text-sm font-medium">
          Stream ended: {event.reason}
        </p>
      );
    default:
      return null;
  }
}

/** The tail's events, newest first; `lagged` and `end` appear inline between changes. */
export function TailEventList({ items }: { items: readonly TailItem[] }) {
  return (
    <ul
      aria-label="Events"
      className="border-line divide-line divide-y rounded-lg border"
    >
      {items.map((item) => (
        <li className="px-3 py-2" key={item.key}>
          <Row event={item.event} />
        </li>
      ))}
    </ul>
  );
}
