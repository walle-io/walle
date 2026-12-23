import type { ChangeEvent } from "react";
import { useCallback } from "react";
import { Button } from "../../components/ui/button";
import { FIELD, HINT, LABEL } from "./fields";
import type { Form, RangeRow } from "./request";
import { instant } from "./request";
import { resolveLocal, zoneLabel } from "./time";

type Update = (patch: Partial<Form>) => void;

/**
 * A time in the browser's zone, with its UTC value beneath, and the choice between the two
 * instants where the clocks show the time twice.
 */
function TimeField({
  idBase,
  which,
  form,
  update,
}: {
  idBase: string;
  which: "since" | "until";
  form: Form;
  update: Update;
}) {
  const text = form[which];
  const picked = which === "since" ? form.sinceOffset : form.untilOffset;
  const all = resolveLocal(text);
  const chosen = instant(text, picked, which);
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      update({ [which]: event.target.value, [`${which}Offset`]: "" }),
    [update, which]
  );
  const choose = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      update({ [`${which}Offset`]: event.target.value }),
    [update, which]
  );
  const wall = text.slice(11);
  const skipped = text !== "" && all.length === 0;
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <label className={LABEL} htmlFor={`${idBase}-${which}`}>
        {which === "since" ? "Since" : "Until (optional)"}
      </label>
      <input
        aria-describedby={text === "" ? undefined : `${idBase}-${which}-note`}
        aria-invalid={skipped ? true : undefined}
        className={FIELD}
        id={`${idBase}-${which}`}
        name={which}
        onChange={type}
        step={1}
        type="datetime-local"
        value={text}
      />
      {all.length > 1 ? (
        <select
          aria-label={`Which ${wall} for ${which}`}
          className={FIELD}
          onChange={choose}
          value={chosen?.offset}
        >
          {all.map((i, n) => (
            <option key={i.offset} value={i.offset}>
              {n === 0 ? "the first" : "the second"} (UTC{i.offset})
            </option>
          ))}
        </select>
      ) : null}
      {chosen ? (
        <p className={HINT} id={`${idBase}-${which}-note`}>
          UTC: <code>{chosen.utc}</code>, sent as UTC{chosen.offset}
        </p>
      ) : null}
      {skipped ? (
        <p className="text-failing text-xs" id={`${idBase}-${which}-note`}>
          This time does not exist in your zone.
        </p>
      ) : null}
    </div>
  );
}

const RANGE_FIELDS = [
  ["partition", "Partition", "partition"],
  ["from", "First offset", "first offset"],
  ["to", "End offset (optional)", "end offset"],
] as const;

function RangeFields({
  idBase,
  form,
  update,
}: {
  idBase: string;
  form: Form;
  update: Update;
}) {
  const { ranges } = form;
  const change = useCallback(
    (id: number, patch: Partial<RangeRow>) =>
      update({
        ranges: ranges.map((r) => (r.id === id ? { ...r, ...patch } : r)),
      }),
    [ranges, update]
  );
  const add = useCallback(
    () =>
      update({
        ranges: [
          ...ranges,
          {
            id: Math.max(0, ...ranges.map((r) => r.id)) + 1,
            partition: "",
            from: "",
            to: "",
          },
        ],
      }),
    [ranges, update]
  );
  const remove = useCallback(
    (id: number) => update({ ranges: ranges.filter((r) => r.id !== id) }),
    [ranges, update]
  );
  return (
    <div className="flex flex-col gap-2">
      {ranges.map((row, i) => (
        <RangeInputs
          idBase={idBase}
          index={i}
          key={row.id}
          onChange={change}
          onRemove={ranges.length > 1 ? remove : undefined}
          row={row}
        />
      ))}
      <div>
        <Button onClick={add} size="sm">
          Add range
        </Button>
      </div>
      <p className={HINT} id={`${idBase}-ranges-hint`}>
        One range per partition. The end offset is not included; empty takes the
        partition's end at the start.
      </p>
    </div>
  );
}

function RangeInputs({
  idBase,
  index,
  row,
  onChange,
  onRemove,
}: {
  idBase: string;
  index: number;
  row: RangeRow;
  onChange: (id: number, patch: Partial<RangeRow>) => void;
  onRemove?: (id: number) => void;
}) {
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      onChange(row.id, { [event.target.name]: event.target.value }),
    [onChange, row.id]
  );
  const remove = useCallback(() => onRemove?.(row.id), [onRemove, row.id]);
  return (
    <div className="flex flex-wrap items-end gap-2">
      {RANGE_FIELDS.map(([name, label, spoken]) => (
        <div className="flex min-w-0 flex-1 basis-24 flex-col gap-1" key={name}>
          <label className={LABEL} htmlFor={`${idBase}-${name}-${row.id}`}>
            {label}
          </label>
          <input
            aria-describedby={`${idBase}-ranges-hint`}
            aria-label={`Range ${index + 1} ${spoken}`}
            autoComplete="off"
            className={`${FIELD} w-full font-mono`}
            id={`${idBase}-${name}-${row.id}`}
            inputMode="numeric"
            name={name}
            onChange={type}
            value={row[name]}
          />
        </div>
      ))}
      {onRemove ? (
        <Button
          aria-label={`Remove range ${index + 1}`}
          onClick={remove}
          size="sm"
        >
          Remove
        </Button>
      ) : null}
    </div>
  );
}

/** A time range or offset ranges; only the chosen one is sent. */
export function SelectionFields({
  idBase,
  form,
  update,
}: {
  idBase: string;
  form: Form;
  update: Update;
}) {
  const byTime = useCallback(() => update({ mode: "time" }), [update]);
  const byOffsets = useCallback(() => update({ mode: "offsets" }), [update]);
  const skipped = (["since", "until"] as const).filter(
    (which) => form[which] !== "" && resolveLocal(form[which]).length === 0
  );
  return (
    <fieldset className="flex flex-col gap-2">
      <legend className={`${LABEL} mb-1`}>What to replay</legend>
      <div className="flex flex-wrap gap-4 text-base">
        <label className="flex items-center gap-2">
          <input
            checked={form.mode === "time"}
            name={`${idBase}-mode`}
            onChange={byTime}
            type="radio"
          />
          Time range
        </label>
        <label className="flex items-center gap-2">
          <input
            checked={form.mode === "offsets"}
            name={`${idBase}-mode`}
            onChange={byOffsets}
            type="radio"
          />
          Offset ranges
        </label>
      </div>
      {form.mode === "time" ? (
        <>
          <p className={HINT}>
            When the changes were appended to walle's log, in your browser's
            zone: {zoneLabel()}.
          </p>
          {/* Always there, so that a new message in it is announced. */}
          <p className="sr-only" role="status">
            {skipped
              .map((w) => `The ${w} time does not exist in your zone.`)
              .join(" ")}
          </p>
          <div className="grid gap-3 sm:grid-cols-2">
            <TimeField
              form={form}
              idBase={idBase}
              update={update}
              which="since"
            />
            <TimeField
              form={form}
              idBase={idBase}
              update={update}
              which="until"
            />
          </div>
        </>
      ) : (
        <RangeFields form={form} idBase={idBase} update={update} />
      )}
    </fieldset>
  );
}
