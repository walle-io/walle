import { FlaskConical } from "lucide-react";
import { useCallback, useState } from "react";
import type { components } from "../../../api/schema.gen";
import { Badge } from "../../../components/ui/badge";
import { Button } from "../../../components/ui/button";
import { EmptyState } from "../../../components/ui/empty-state";
import { JsonView } from "../../../components/ui/json-view";
import { ChangeView } from "./change-view";

type Response = components["schemas"]["DryRunResponse"];
type Sample = components["schemas"]["DryRunSample"];
type Outcome = components["schemas"]["DryRunOutcome"];

function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) {
    return true;
  }
  if (typeof a !== "object" || typeof b !== "object" || !a || !b) {
    return false;
  }
  if (Array.isArray(a) !== Array.isArray(b)) {
    return false;
  }
  const x = a as Record<string, unknown>;
  const y = b as Record<string, unknown>;
  const keys = Object.keys(x);
  return (
    keys.length === Object.keys(y).length &&
    keys.every((k) => k in y && deepEqual(x[k], y[k]))
  );
}

/** A change as compact rows, or as the exact payload JSON while `raw` is set. */
function Change({
  value,
  label,
  raw,
}: {
  value: unknown;
  label: string;
  raw: boolean;
}) {
  return raw ? (
    <JsonView label={label} value={value} />
  ) : (
    <ChangeView label={label} value={value} />
  );
}

function Route({ id, route }: { id: string; route: unknown }) {
  return (
    <div className="flex flex-col gap-1">
      <span className="text-muted text-sm">Route</span>
      <JsonView label={`Route of ${id}`} value={route} />
    </div>
  );
}

function Delivered({
  id,
  staged,
  outputs,
  raw,
}: {
  raw: boolean;
  id: string;
  staged: Sample["staged"];
  outputs: Extract<Outcome, { kind: "delivered" }>["outputs"];
}) {
  // An output the functions left as the built-ins produced it is not shown twice.
  const same = outputs.map((o) => staged.some((s) => deepEqual(s, o.change)));
  const unchanged = outputs.length === 1 && same[0];
  return (
    <div className="flex flex-col gap-2">
      <Badge tone="healthy">
        Delivered: {outputs.length} output{outputs.length === 1 ? "" : "s"}
        {unchanged ? ", unchanged" : ""}
      </Badge>
      {outputs.map((o, i) => (
        // biome-ignore lint/suspicious/noArrayIndexKey: outputs are static
        <div className="flex flex-col gap-1" key={i}>
          {outputs.length > 1 ? (
            <span className="text-muted text-sm">
              Output {i + 1}
              {same[i] ? ": unchanged" : ""}
            </span>
          ) : null}
          {same[i] ? null : (
            <Change
              label={`Output ${i + 1} of ${id}`}
              raw={raw}
              value={o.change}
            />
          )}
          {o.route === null ? null : (
            <Route id={`output ${i + 1} of ${id}`} route={o.route} />
          )}
        </div>
      ))}
    </div>
  );
}

function OutcomeView({
  sample,
  id,
  raw,
}: {
  sample: Sample;
  id: string;
  raw: boolean;
}) {
  const { outcome } = sample;
  switch (outcome.kind) {
    case "delivered":
      return (
        <Delivered
          id={id}
          outputs={outcome.outputs}
          raw={raw}
          staged={sample.staged}
        />
      );
    case "filtered":
      return (
        <p className="text-sm">
          <Badge tone="paused">Filtered</Badge> {outcome.reason}
        </p>
      );
    case "failed":
      return (
        <p className="text-sm">
          <Badge tone="failing">Failed</Badge> at {outcome.stage}:{" "}
          {outcome.message}
        </p>
      );
    default:
      return (
        <p className="text-sm">
          <Badge tone="lagging">Would retry</Badge> {outcome.reason}
        </p>
      );
  }
}

function SampleCard({ sample }: { sample: Sample }) {
  const id = `${sample.partition}:${sample.offset}`;
  const [raw, setRaw] = useState(false);
  const toggle = useCallback(() => setRaw((v) => !v), []);
  return (
    <li className="border-line flex flex-col gap-2 rounded-lg border px-3 py-2">
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-mono text-sm">Offset {sample.offset}</span>
        <Badge>partition {sample.partition}</Badge>
        <Button
          aria-pressed={raw}
          className="ml-auto"
          onClick={toggle}
          size="sm"
          variant="ghost"
        >
          Raw JSON
        </Button>
      </div>
      {sample.staged.length > 0 ? (
        sample.staged.map((c, i) => (
          <Change
            // biome-ignore lint/suspicious/noArrayIndexKey: staged changes are static
            key={i}
            label={`Staged change ${i + 1} of ${id}`}
            raw={raw}
            value={c}
          />
        ))
      ) : (
        <p className="text-muted text-sm">
          No staged change: it left before the functions.
        </p>
      )}
      <OutcomeView id={id} raw={raw} sample={sample} />
    </li>
  );
}

/** A dry run's samples, one card each, newest first; the hint stands in for an empty log. */
export function TryResults({ result }: { result: Response }) {
  if (result.samples.length === 0) {
    return (
      <EmptyState icon={FlaskConical} title="No changes to try">
        {result.hint ?? "No changes matched."}
      </EmptyState>
    );
  }
  return (
    <div className="flex flex-col gap-2">
      <p className="text-muted text-sm">
        {result.samples.length} sample
        {result.samples.length === 1 ? "" : "s"}: {result.from_log} from the
        log, {result.waited} arrived while waiting; {result.scanned} log entries
        read.
      </p>
      <ul aria-label="Samples" className="flex flex-col gap-2">
        {result.samples.map((s) => (
          <SampleCard key={`${s.partition}:${s.offset}`} sample={s} />
        ))}
      </ul>
    </div>
  );
}
