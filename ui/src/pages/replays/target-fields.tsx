import { useQuery } from "@tanstack/react-query";
import type { ChangeEvent } from "react";
import { useCallback } from "react";
import type { components } from "../../api/schema.gen";
import { FIELD, HINT, LABEL } from "./fields";
import { replaysQuery } from "./queries";
import type { Form } from "./request";

type PipelineStatus = components["schemas"]["PipelineStatus"];

/** Where the replay goes: the pipeline's sink, or a target its config names. */
export function TargetFields({
  form,
  idBase,
  update,
}: {
  form: Form;
  idBase: string;
  update: (patch: Partial<Form>) => void;
}) {
  // No route lists a pipeline's `replay.targets`: suggest the ones replays have gone to.
  const past = useQuery({
    ...replaysQuery(form.pipeline),
    enabled: form.pipeline !== "" && form.target === "named",
  }).data;
  const names = [...new Set((past ?? []).flatMap((r) => r.target ?? []))];
  const pick = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      update({ target: event.target.value as Form["target"] }),
    [update]
  );
  const name = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      update({ targetName: event.target.value }),
    [update]
  );
  return (
    <div className="flex flex-col gap-2">
      <div className="flex flex-col gap-1">
        <label className={LABEL} htmlFor={`${idBase}-target`}>
          Target
        </label>
        <select
          className={FIELD}
          id={`${idBase}-target`}
          onChange={pick}
          value={form.target}
        >
          <option value="own">The pipeline's own sink</option>
          <option value="named">A named replay target</option>
        </select>
      </div>
      {form.target === "named" ? (
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor={`${idBase}-target-name`}>
            Target name
          </label>
          <input
            aria-describedby={`${idBase}-target-hint`}
            autoCapitalize="off"
            autoComplete="off"
            className={`${FIELD} font-mono`}
            id={`${idBase}-target-name`}
            list={`${idBase}-targets`}
            onChange={name}
            spellCheck={false}
            value={form.targetName}
          />
          <datalist id={`${idBase}-targets`}>
            {names.map((n) => (
              <option key={n} value={n} />
            ))}
          </datalist>
          <p className={HINT} id={`${idBase}-target-hint`}>
            A name under the pipeline's <code>replay.targets</code> in the
            config.
          </p>
        </div>
      ) : null}
    </div>
  );
}

/** The sink by name, for the warning before a start. */
function destination(form: Form, pipeline: PipelineStatus | undefined) {
  if (form.target === "named") {
    const name = form.targetName.trim();
    return name === ""
      ? "a named replay target (not named yet)"
      : `the replay target "${name}"`;
  }
  const kind = pipeline ? `${pipeline.sink.kind} ` : "";
  return `the pipeline's own ${kind}sink`;
}

/** What an operator has to know before starting: order, destination, and a paused pipeline. */
export function ReplayWarning({
  form,
  pipeline,
}: {
  form: Form;
  pipeline: PipelineStatus | undefined;
}) {
  return (
    <div className="border-line bg-lagging-soft text-ink flex flex-col gap-1 rounded-md border px-3 py-2 text-sm">
      <p>
        Replayed changes go out beside live ones: a consumer that applies state
        may see an old value after a newer one. Order by <code>position</code>{" "}
        or <code>offset</code> where that matters.
      </p>
      <p data-testid="replay-destination">
        They go to <strong>{destination(form, pipeline)}</strong>.
      </p>
      {pipeline?.paused.requested ? (
        <p>This pipeline is paused: the replay waits until it is resumed.</p>
      ) : null}
    </div>
  );
}
