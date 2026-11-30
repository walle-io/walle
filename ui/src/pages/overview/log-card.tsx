import { TriangleAlert } from "lucide-react";
import type { components } from "../../api/schema.gen";
import { Card } from "../../components/ui/card";
import {
  formatBytes,
  formatDuration,
  formatIn,
  formatNumber,
} from "../../components/ui/format";
import { Stat, StatGroup } from "../../components/ui/stat";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

type LogStatus = components["schemas"]["LogStatus"];
type BlockedView = components["schemas"]["BlockedView"];

/** Why readers' appends are held: the pipelines whose backlog is full, and the limits reached. */
export function BlockedBanner({
  blocked,
  what = "Readers are stopped",
}: {
  blocked: BlockedView;
  what?: string;
}) {
  return (
    <p
      className="border-line bg-failing-soft text-ink flex items-start gap-1.5 rounded-md border px-3 py-2 text-sm"
      role="alert"
    >
      <TriangleAlert
        aria-hidden="true"
        className="text-failing mt-0.5 size-4 shrink-0"
      />
      <span>
        {what}: backlog of {blocked.pipelines.join(", ")} reached{" "}
        {blocked.reasons.join(", ")}. The WAL is retained on the sources until
        it is delivered or the limit is raised.
      </span>
    </p>
  );
}

/** The internal log as a whole: what it holds, what holds it back, and groups nobody consumes. */
export function LogCard({ log }: { log: LogStatus }) {
  return (
    <Card title="Log">
      <div className="flex flex-col gap-4">
        {log.blocked ? <BlockedBanner blocked={log.blocked} /> : null}
        <StatGroup>
          <Stat
            hint={`${formatBytes(log.physical_bytes)} in the system DB`}
            label="Size"
            value={formatBytes(log.bytes)}
          />
          <Stat label="Entries" value={formatNumber(log.entries)} />
          <Stat
            hint={`kept ${formatDuration(log.retention.keep_secs)} after delivery`}
            label="Oldest"
            value={
              log.oldest_age_secs === null
                ? null
                : formatDuration(log.oldest_age_secs)
            }
          />
        </StatGroup>
        {log.orphans.length > 0 ? (
          <section
            aria-labelledby="log-orphans"
            className="flex flex-col gap-2"
          >
            <h3 className="text-sm font-semibold" id="log-orphans">
              Orphaned groups
            </h3>
            <p className="text-muted text-sm">
              No running instance has these pipelines. They keep their entries
              in the log until they are forgotten.
            </p>
            <Table aria-label="Orphaned groups">
              <THead>
                <Tr>
                  <Th>Group</Th>
                  <Th>Holds</Th>
                  <Th>Forgotten</Th>
                </Tr>
              </THead>
              <TBody>
                {log.orphans.map((o) => (
                  <Tr key={o.group}>
                    <Td label="Group">{o.group}</Td>
                    <Td label="Holds">
                      {formatNumber(o.entries)} entries, {formatBytes(o.bytes)}
                    </Td>
                    <Td label="Forgotten">
                      {o.forget_at === null ? (
                        <span className="text-muted">never</span>
                      ) : (
                        <time dateTime={o.forget_at} title={o.forget_at}>
                          {formatIn(o.forget_at)}
                        </time>
                      )}
                    </Td>
                  </Tr>
                ))}
              </TBody>
            </Table>
          </section>
        ) : null}
      </div>
    </Card>
  );
}
