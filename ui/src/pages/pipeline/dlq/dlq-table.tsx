import { Eye } from "lucide-react";
import { useCallback } from "react";
import type { components } from "../../../api/schema.gen";
import { Badge } from "../../../components/ui/badge";
import { Button } from "../../../components/ui/button";
import { formatAgo, formatBytes } from "../../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../../components/ui/table";

export type ParkedView = components["schemas"]["ParkedView"];

function Row({
  entry,
  selected,
  dataRead,
  onToggle,
  onOpen,
}: {
  entry: ParkedView;
  selected: boolean;
  dataRead: boolean;
  onToggle: (id: number) => void;
  onOpen: (id: number) => void;
}) {
  const { id } = entry;
  const toggle = useCallback(() => onToggle(id), [onToggle, id]);
  const open = useCallback(() => onOpen(id), [onOpen, id]);
  return (
    <Tr>
      <Td label="Select">
        <input
          aria-label={`Select change ${id}`}
          checked={selected}
          className="size-4"
          onChange={toggle}
          type="checkbox"
        />
      </Td>
      <Td label="Id" numeric>
        {id}
      </Td>
      <Td label="Partition" numeric>
        {entry.partition}
      </Td>
      <Td label="Offset" numeric>
        {entry.offset}
      </Td>
      <Td label="Status">
        <Badge tone={entry.status === "dead" ? "failing" : "lagging"}>
          {entry.status}
        </Badge>
      </Td>
      <Td label="Attempts" numeric>
        {entry.attempts}
      </Td>
      <Td label="Error">
        <span>{entry.error_kind}</span>
        {entry.error_status === null ? null : (
          <span className="text-muted num ml-1.5">{entry.error_status}</span>
        )}
      </Td>
      <Td label="Key">
        {dataRead ? (
          <code className="block max-w-40 truncate" title={entry.key ?? ""}>
            {entry.key}
          </code>
        ) : (
          <span className="text-faint">hidden</span>
        )}
      </Td>
      <Td label="Size" numeric>
        {formatBytes(entry.bytes)}
      </Td>
      <Td label="Parked">
        <time dateTime={entry.created_at} title={entry.created_at}>
          {formatAgo(entry.created_at)}
        </time>
      </Td>
      <Td label="Details">
        <Button
          aria-label={`Details of change ${id}`}
          onClick={open}
          size="icon"
          variant="ghost"
        >
          <Eye aria-hidden="true" className="size-4" />
        </Button>
      </Td>
    </Tr>
  );
}

/** The parked changes loaded so far, with a checkbox per row. Under `md` it is stacked cards. */
export function DlqTable({
  items,
  selected,
  dataRead,
  onToggle,
  onToggleAll,
  onOpen,
}: {
  items: ParkedView[];
  selected: ReadonlySet<number>;
  dataRead: boolean;
  onToggle: (id: number) => void;
  onToggleAll: (all: boolean) => void;
  onOpen: (id: number) => void;
}) {
  const all = items.length > 0 && items.every((e) => selected.has(e.id));
  const toggleAll = useCallback(() => onToggleAll(!all), [onToggleAll, all]);
  return (
    <Table aria-label="Parked changes">
      <THead>
        <Tr>
          <Th>
            <input
              aria-label="Select all loaded changes"
              checked={all}
              className="size-4"
              onChange={toggleAll}
              type="checkbox"
            />
          </Th>
          <Th>Id</Th>
          <Th>Partition</Th>
          <Th>Offset</Th>
          <Th>Status</Th>
          <Th>Attempts</Th>
          <Th>Error</Th>
          <Th>Key</Th>
          <Th>Size</Th>
          <Th>Parked</Th>
          <Th>
            <span className="sr-only">Details</span>
          </Th>
        </Tr>
      </THead>
      <TBody>
        {items.map((entry) => (
          <Row
            dataRead={dataRead}
            entry={entry}
            key={entry.id}
            onOpen={onOpen}
            onToggle={onToggle}
            selected={selected.has(entry.id)}
          />
        ))}
      </TBody>
    </Table>
  );
}
