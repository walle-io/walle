import type { ReactNode } from "react";
import type { components } from "../../api/schema.gen";
import { Card } from "../../components/ui/card";
import { ManagedByBadge } from "../../components/ui/managed-by-badge";

type PipelineStatus = components["schemas"]["PipelineStatus"];

function Row({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid gap-0.5 sm:grid-cols-[9rem_1fr] sm:gap-3">
      <dt className="text-muted text-sm">{label}</dt>
      <dd className="min-w-0 break-words">{children}</dd>
    </div>
  );
}

const none = <span className="text-faint">none</span>;

function Lines({ items }: { items: string[] }) {
  return items.length === 0 ? (
    none
  ) : (
    <ul className="flex flex-col gap-0.5">
      {items.map((line) => (
        <li className="font-mono text-sm" key={line}>
          {line}
        </li>
      ))}
    </ul>
  );
}

/** The configuration as read-only text; it comes from the YAML file (D17). */
export function PipelineConfig({ pipeline: p }: { pipeline: PipelineStatus }) {
  const routes = Object.entries(p.route);
  return (
    <Card
      actions={<ManagedByBadge managedBy={p.managed_by} />}
      title="Configuration"
    >
      <dl className="flex flex-col gap-2">
        <Row label="Source">{p.source}</Row>
        <Row label="Sink">
          <span className="font-mono">{p.sink.kind}</span>
        </Row>
        <Row label="Delivery">{p.sink.delivery.replaceAll("_", " ")}</Row>
        <Row label="Tables">
          {p.tables.include === null ? (
            <span className="text-muted">every published table</span>
          ) : (
            <span className="font-mono text-sm">
              {p.tables.include.join(", ")}
            </span>
          )}
        </Row>
        <Row label="Excluded tables">
          {p.tables.exclude.length === 0 ? (
            none
          ) : (
            <Lines items={p.tables.exclude} />
          )}
        </Row>
        <Row label="Ops">
          <span className="font-mono text-sm">{p.ops.join(", ")}</span>
        </Row>
        <Row label="Filter">
          {p.filter === null ? (
            none
          ) : (
            <span className="font-mono text-sm">{p.filter}</span>
          )}
        </Row>
        <Row label="Routes">
          {routes.length === 0 ? (
            none
          ) : (
            <Lines
              items={routes.map(([target, rule]) => `${target}: ${rule}`)}
            />
          )}
        </Row>
        <Row label="Columns">
          <Lines items={p.columns} />
        </Row>
        <Row label="On failure">{p.on_failure}</Row>
      </dl>
      <p className="text-faint mt-3 text-xs">
        Edit the YAML config and reload walle to change any of this.
      </p>
    </Card>
  );
}
