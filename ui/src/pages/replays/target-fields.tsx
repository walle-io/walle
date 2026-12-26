import type { ChangeEvent } from "react";
import { useCallback } from "react";
import type { components } from "../../api/schema.gen";
import { FIELD, LABEL } from "./fields";
import type { Form } from "./request";

type PipelineStatus = components["schemas"]["PipelineStatus"];

function ownSink(pipeline: PipelineStatus | undefined) {
  const sink = pipeline?.sink;
  return `The pipeline's own sink${sink ? ` (${sink.kind}, ${sink.delivery})` : ""}`;
}

/** Where the replay goes: the pipeline's sink, or a target its config names. */
export function TargetFields({
  form,
  idBase,
  pipeline,
  update,
}: {
  form: Form;
  idBase: string;
  pipeline: PipelineStatus | undefined;
  update: (patch: Partial<Form>) => void;
}) {
  const targets = pipeline?.replay_targets ?? [];
  // Chosen for another pipeline: shown, so that what is sent is what is seen.
  const foreign =
    form.target !== "" && !targets.some((t) => t.name === form.target);
  const pick = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      update({ target: event.target.value }),
    [update]
  );
  return (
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
        <option value="">{ownSink(pipeline)}</option>
        {targets.map((t) => (
          <option key={t.name} value={t.name}>
            {`${t.name} (${t.kind}, ${t.delivery})`}
          </option>
        ))}
        {foreign ? (
          <option value={form.target}>
            {`${form.target} (not a target of this pipeline)`}
          </option>
        ) : null}
      </select>
    </div>
  );
}

/** Where the changes go, for the warning before a start. */
function destination(form: Form, pipeline: PipelineStatus | undefined) {
  if (form.target !== "") {
    const target = pipeline?.replay_targets.find((t) => t.name === form.target);
    // The target's own address does not count then, so its name would say the wrong place.
    return target && target.routed_by.length > 0
      ? `where the pipeline's route says (it sets ${target.routed_by.join(", ")}), as live ones do`
      : `to the replay target "${form.target}"`;
  }
  const kind = pipeline ? `${pipeline.sink.kind} ` : "";
  return `to the pipeline's own ${kind}sink`;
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
        may see an old value after a newer one. Order by <code>offset</code>{" "}
        where that matters, and by <code>output_index</code> within one change
        that the transform turned into several.
      </p>
      <p data-testid="replay-destination">
        They go <strong>{destination(form, pipeline)}</strong>.
      </p>
      {pipeline?.paused.requested ? (
        <p>This pipeline is paused: the replay waits until it is resumed.</p>
      ) : null}
    </div>
  );
}
