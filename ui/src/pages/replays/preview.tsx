import { useCallback } from "react";
import type { TrimmedPartition } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { Button } from "../../components/ui/button";
import { formatNumber } from "../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";
import type { Built } from "./request";

type ReplayPreview = components["schemas"]["ReplayPreview"];

/** Brings a result into view and to the keyboard when it appears. */
export const focusIt = (element: HTMLElement | null) => element?.focus();

/** What a dry run answered: the ranges, and the most a start would deliver. */
export function PreviewResult({
  preview,
  sent: { tables, keys },
  open,
  whatIsLeft,
}: {
  preview: ReplayPreview;
  /** What the start would send of the selection. */
  sent: Built;
  /** Some end is taken again at start. */
  open: boolean;
  whatIsLeft: boolean;
}) {
  return (
    <section
      aria-label="What would be replayed"
      className="flex flex-col gap-2 rounded-md"
      ref={focusIt}
      tabIndex={-1}
    >
      <p className="text-sm">
        Tables:{" "}
        <strong>
          {tables.length > 0
            ? tables.join(", ")
            : "every table the pipeline selects"}
        </strong>
        . Keys:{" "}
        <strong>
          {keys === 0 ? "every key" : `${keys} key${keys === 1 ? "" : "s"}`}
        </strong>
        .
      </p>
      {preview.routed_by.length > 0 ? (
        <p className="text-lagging text-sm" data-testid="replay-routed">
          The pipeline's route sets <code>{preview.routed_by.join(", ")}</code>,
          which takes the place of the target's own: replayed changes may go to
          the same place as live ones.
        </p>
      ) : null}
      {whatIsLeft ? (
        <p className="text-lagging text-sm">
          Trimmed entries are left out: this replays only what is left. Entries
          trimmed before you start are left out too, so the start may move up.
        </p>
      ) : null}
      <Table aria-label="Preview">
        <THead>
          <Tr>
            <Th>Partition</Th>
            <Th>From</Th>
            <Th>To (not included)</Th>
            <Th>Entries</Th>
          </Tr>
        </THead>
        <TBody>
          {preview.ranges.map((r) => (
            <Tr key={r.partition}>
              <Td label="Partition" numeric>
                {r.partition}
              </Td>
              <Td label="From" numeric>
                {formatNumber(r.from)}
              </Td>
              <Td label="To (not included)" numeric>
                {formatNumber(r.to)}
              </Td>
              <Td label="Entries" numeric>
                {formatNumber(r.to - r.from)}
              </Td>
            </Tr>
          ))}
        </TBody>
      </Table>
      <p className="text-sm">
        <strong>At most {formatNumber(preview.max_entries)} changes</strong>:
        the log entries in these ranges, counted before the table, key and
        pipeline filters.
        {open ? " The end is open, so it is taken again when you start." : ""}
      </p>
    </section>
  );
}

/** The partitions whose selected entries are gone, and the offer to replay what is left. */
export function Trimmed({
  partitions,
  detail,
  since,
  onReplayLeft,
}: {
  partitions: TrimmedPartition[];
  detail: string;
  /** The UTC start of a time range, which is what was asked for in each partition. */
  since?: string;
  onReplayLeft: () => void;
}) {
  const times = partitions.some((p) => p.oldest_append_at);
  const unsure = partitions.some((p) => !p.deleted);
  const left = useCallback(() => onReplayLeft(), [onReplayLeft]);
  return (
    <section
      aria-label="Trimmed entries"
      className="flex flex-col gap-2 rounded-md"
      ref={focusIt}
      tabIndex={-1}
    >
      <p className="text-failing text-sm" role="alert">
        {partitions.some((p) => p.deleted)
          ? "Part of this selection is no longer in the log."
          : "Part of this selection may have been deleted from the log."}{" "}
        Nothing was started.
      </p>
      <Table aria-label="Trimmed partitions">
        <THead>
          <Tr>
            <Th>Partition</Th>
            {unsure ? <Th>Deleted</Th> : null}
            <Th>Asked for</Th>
            <Th>Log starts at offset</Th>
            {times ? <Th>Oldest retained entry</Th> : null}
          </Tr>
        </THead>
        <TBody>
          {partitions.map((p) => (
            <Tr key={p.partition}>
              <Td label="Partition" numeric>
                {p.partition}
              </Td>
              {unsure ? (
                <Td label="Deleted">{p.deleted ? "yes" : "possibly"}</Td>
              ) : null}
              <Td label="Asked for">
                {p.from === null || p.from === undefined
                  ? `since ${since ?? "the start time"}`
                  : `offset ${p.from}`}
              </Td>
              <Td label="Log starts at offset" numeric>
                {p.start}
              </Td>
              {times ? (
                <Td label="Oldest retained entry">
                  {p.oldest_append_at ?? "nothing retained"}
                </Td>
              ) : null}
            </Tr>
          ))}
        </TBody>
      </Table>
      {detail ? <p className="text-muted text-sm">{detail}</p> : null}
      <div>
        <Button onClick={left}>Preview what is left</Button>
      </div>
    </section>
  );
}
