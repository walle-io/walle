import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Card } from "../../components/ui/card";
import { formatDuration } from "../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

type ClusterViewBody = components["schemas"]["ClusterViewBody"];
type ClusterLease = components["schemas"]["ClusterLease"];

/** A lease nobody holds: released, or expired without a taker. */
export function isUnheld(lease: ClusterLease): boolean {
  return lease.holder === null || lease.expires_in_ms <= 0;
}

/**
 * Whether an unheld lease needs somebody. A replay's does not: nobody holds it while the replay
 * waits its turn, and one that has ended leaves its last row until the janitor deletes it.
 */
export function needsHolder(lease: ClusterLease): boolean {
  return isUnheld(lease) && lease.kind !== "replay";
}

function expiry(ms: number): string {
  return ms <= 0 ? "expired" : `in ${formatDuration(ms / 1000)}`;
}

function roleCounts(members: ClusterViewBody["members"]) {
  const byRole = new Map<string, Set<string>>();
  for (const m of members) {
    for (const role of m.roles) {
      byRole.set(role, (byRole.get(role) ?? new Set()).add(m.instance));
    }
  }
  return [...byRole].sort(([a], [b]) => a.localeCompare(b));
}

/**
 * The cluster (D11): mode, members per role, and every lease with the unheld ones highlighted.
 * Read only. Nothing is shown in single mode.
 */
export function ClusterCard({ cluster }: { cluster: ClusterViewBody }) {
  if (cluster.mode === "single") {
    return null;
  }
  const unheld = cluster.leases.filter(needsHolder);
  const roles = roleCounts(cluster.members);
  return (
    <Card
      actions={<Badge tone="accent">{cluster.mode}</Badge>}
      bodyClassName="p-0 md:p-0"
      title="Cluster"
    >
      <p className="text-muted border-line border-b px-4 py-2 text-sm">
        {roles.length === 0
          ? "No members."
          : roles
              .map(
                ([role, instances]) =>
                  `${instances.size} ${role} member${instances.size === 1 ? "" : "s"}`
              )
              .join(" · ")}
      </p>
      {unheld.length > 0 ? (
        <p
          className="text-failing border-line border-b px-4 py-2 text-sm"
          role="alert"
        >
          {unheld.length} unheld: {unheld.map((l) => l.name).join(", ")}
        </p>
      ) : null}
      <Table aria-label="Leases">
        <THead>
          <Tr>
            <Th>Lease</Th>
            <Th>Holder</Th>
            <Th>Epoch</Th>
            <Th>Expires</Th>
          </Tr>
        </THead>
        <TBody>
          {cluster.leases.map((l) => (
            <Tr
              className={needsHolder(l) ? "bg-failing-soft" : undefined}
              key={l.name}
            >
              <Td label="Lease">
                <code className="text-sm">{l.name}</code>
              </Td>
              <Td label="Holder">
                {isUnheld(l) ? (
                  <Badge tone={needsHolder(l) ? "failing" : "neutral"}>
                    unheld
                  </Badge>
                ) : (
                  (l.hostname ?? l.holder)
                )}
              </Td>
              <Td label="Epoch">{l.epoch}</Td>
              <Td label="Expires">{expiry(l.expires_in_ms)}</Td>
            </Tr>
          ))}
        </TBody>
      </Table>
      <Table aria-label="Members">
        <THead>
          <Tr>
            <Th>Scope</Th>
            <Th>Host</Th>
            <Th>Config</Th>
            <Th>Expires</Th>
          </Tr>
        </THead>
        <TBody>
          {cluster.members.map((m) => (
            <Tr key={`${m.scope}/${m.instance}`}>
              <Td label="Scope">
                <code className="text-sm">{m.scope}</code>
              </Td>
              <Td label="Host">{m.hostname ?? m.instance}</Td>
              <Td label="Config">
                <code className="text-muted text-sm">
                  {m.digest.slice(0, 8)}
                </code>
              </Td>
              <Td label="Expires">{expiry(m.expires_in_ms)}</Td>
            </Tr>
          ))}
        </TBody>
      </Table>
    </Card>
  );
}
