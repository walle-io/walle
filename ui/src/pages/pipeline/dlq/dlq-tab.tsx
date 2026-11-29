import { useInfiniteQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { Inbox } from "lucide-react";
import type { ChangeEvent } from "react";
import { useCallback, useMemo, useState } from "react";
import { api, unwrap } from "../../../api/client";
import type { components } from "../../../api/schema.gen";
import type { DlqStatus } from "../../../app/router";
import { hasDataRead } from "../../../auth/can";
import { useMe } from "../../../auth/me";
import { Button } from "../../../components/ui/button";
import { EmptyState } from "../../../components/ui/empty-state";
import { Skeleton } from "../../../components/ui/skeleton";
import { DlqActions } from "./dlq-actions";
import { DlqEntryDrawer } from "./dlq-entry-drawer";
import { DlqTable } from "./dlq-table";
import { TombstonesPanel } from "./tombstones-panel";

type PipelineStatus = components["schemas"]["PipelineStatus"];

const PAGE_SIZE = 50;
const FIELD =
  "border-line-strong bg-surface h-8 rounded-md border px-2 text-base";

/** The dead-letter queue of one pipeline: filters in the URL, paging, selection and actions. */
export function DlqTab({
  pipeline,
  status,
  partition,
}: {
  pipeline: PipelineStatus;
  status?: DlqStatus;
  partition?: number;
}) {
  const { id } = pipeline;
  const dataRead = hasDataRead(useMe().data);
  const navigate = useNavigate();
  const [selected, setSelected] = useState<ReadonlySet<number>>(new Set());
  const [openId, setOpenId] = useState<number | null>(null);

  const q = useInfiniteQuery({
    queryKey: ["dlq", id, "list", status ?? null, partition ?? null],
    queryFn: async ({ pageParam }) =>
      unwrap(
        await api.GET("/api/v1/pipelines/{pipeline}/dlq", {
          params: {
            path: { pipeline: id },
            query: { status, partition, limit: PAGE_SIZE, after: pageParam },
          },
        })
      ),
    initialPageParam: undefined as number | undefined,
    getNextPageParam: (page) => page.next_after ?? undefined,
    refetchInterval: 10_000,
  });
  const items = useMemo(
    () => q.data?.pages.flatMap((page) => page.items) ?? [],
    [q.data]
  );

  const filter = useCallback(
    (next: { status?: DlqStatus; partition?: number }) => {
      setSelected(new Set());
      navigate({
        to: "/pipelines/$pipeline",
        params: { pipeline: id },
        search: { tab: "dlq", ...next },
      });
    },
    [navigate, id]
  );
  const pickStatus = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) => {
      const v = event.target.value;
      filter({
        status: v === "retrying" || v === "dead" ? v : undefined,
        partition,
      });
    },
    [filter, partition]
  );
  const pickPartition = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => {
      const n = Number.parseInt(event.target.value, 10);
      filter({
        status,
        partition: Number.isInteger(n) && n >= 0 ? n : undefined,
      });
    },
    [filter, status]
  );
  const toggle = useCallback((rowId: number) => {
    setSelected((prev) => {
      const next = new Set(prev);
      if (!next.delete(rowId)) {
        next.add(rowId);
      }
      return next;
    });
  }, []);
  const toggleAll = useCallback(
    (all: boolean) =>
      setSelected(all ? new Set(items.map((e) => e.id)) : new Set()),
    [items]
  );
  const clear = useCallback(() => setSelected(new Set()), []);
  const closeDrawer = useCallback(() => setOpenId(null), []);
  const loadMore = useCallback(() => q.fetchNextPage(), [q]);
  const opened = items.find((e) => e.id === openId);

  return (
    <div className="flex flex-col gap-4 pt-3">
      <div className="flex flex-wrap items-end gap-3">
        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor="dlq-status">
            Status
          </label>
          <select
            className={FIELD}
            id="dlq-status"
            onChange={pickStatus}
            value={status ?? ""}
          >
            <option value="">All</option>
            <option value="retrying">Retrying</option>
            <option value="dead">Dead</option>
          </select>
        </div>
        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor="dlq-partition">
            Partition
          </label>
          <input
            className={`${FIELD} w-24`}
            id="dlq-partition"
            inputMode="numeric"
            min={0}
            onChange={pickPartition}
            placeholder="any"
            type="number"
            value={partition ?? ""}
          />
        </div>
      </div>

      <DlqActions
        dead={pipeline.parked.dead.messages}
        onDone={clear}
        parked={
          pipeline.parked.dead.messages + pipeline.parked.retrying.messages
        }
        pipeline={id}
        selected={[...selected]}
      />

      {dataRead ? null : (
        <p className="text-muted text-sm" role="note">
          Key, last error and change payload are hidden: needs data:read.
        </p>
      )}

      {q.isPending ? <Skeleton className="h-32" /> : null}
      {q.isError ? (
        <p className="text-failing text-sm" role="alert">
          Could not load the dead-letter queue.
        </p>
      ) : null}
      {q.isSuccess && items.length === 0 ? (
        <EmptyState icon={Inbox} title="Nothing parked">
          Changes the sink rejects land here after their retries, and can be
          retried, skipped or discarded.
        </EmptyState>
      ) : null}
      {items.length > 0 ? (
        <DlqTable
          dataRead={dataRead}
          items={items}
          onOpen={setOpenId}
          onToggle={toggle}
          onToggleAll={toggleAll}
          selected={selected}
        />
      ) : null}
      {q.hasNextPage ? (
        <div>
          <Button onClick={loadMore} pending={q.isFetchingNextPage}>
            Load more
          </Button>
        </div>
      ) : null}

      <TombstonesPanel dataRead={dataRead} pipeline={id} />

      {opened ? (
        <DlqEntryDrawer
          dataRead={dataRead}
          entry={opened}
          onClose={closeDrawer}
          pipeline={id}
        />
      ) : null}
    </div>
  );
}
