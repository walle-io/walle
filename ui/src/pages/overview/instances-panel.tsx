import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Card } from "../../components/ui/card";
import { formatAgo } from "../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

type InstanceEntry = components["schemas"]["InstanceEntry"];

/** Every walle instance, warning on a stale heartbeat and on a config that differs. */
export function InstancesPanel({ instances }: { instances: InstanceEntry[] }) {
  const stale = instances.filter((i) => i.stale).length;
  const differing = instances.filter((i) => !i.config_matches).length;
  return (
    <Card bodyClassName="p-0 md:p-0" title="Instances">
      {stale > 0 || differing > 0 ? (
        <p className="text-lagging border-line border-b px-4 py-2 text-sm">
          {stale > 0 ? `${stale} stale. ` : ""}
          {differing > 0 ? `${differing} running a different config.` : ""}
        </p>
      ) : null}
      <Table>
        <THead>
          <Tr>
            <Th>Host</Th>
            <Th>Roles</Th>
            <Th>Version</Th>
            <Th>Last seen</Th>
            <Th>Health</Th>
          </Tr>
        </THead>
        <TBody>
          {instances.map((i) => (
            <Tr key={i.id}>
              <Td label="Host">
                <span className="font-medium">{i.hostname}</span>
              </Td>
              <Td label="Roles">{i.roles.join(", ")}</Td>
              <Td label="Version">{i.version}</Td>
              <Td label="Last seen">
                <time dateTime={i.last_seen}>{formatAgo(i.last_seen)}</time>
              </Td>
              <Td label="Health">
                <span className="flex flex-wrap gap-1">
                  {i.stale ? <Badge tone="failing">stale</Badge> : null}
                  {i.config_matches ? null : (
                    <Badge tone="lagging">config differs</Badge>
                  )}
                  {i.readiness.ready && !i.stale && i.config_matches ? (
                    <Badge tone="healthy">ready</Badge>
                  ) : null}
                  {i.readiness.ready ? null : (
                    <Badge tone="neutral">not ready</Badge>
                  )}
                </span>
              </Td>
            </Tr>
          ))}
        </TBody>
      </Table>
    </Card>
  );
}
