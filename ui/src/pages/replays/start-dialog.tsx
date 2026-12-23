import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import type { ChangeEvent, FormEvent } from "react";
import { useCallback, useId, useRef, useState } from "react";
import { ApiProblem, api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { pipelinesQuery } from "../../app/queries";
import { Button } from "../../components/ui/button";
import { Dialog } from "../../components/ui/dialog";
import { useToast } from "../../components/ui/toast";
import { problemText } from "../backfills/backfill-row";
import { FIELD, HINT, LABEL } from "./fields";
import { PreviewResult, Trimmed } from "./preview";
import type { Form } from "./request";
import { emptyForm, instant, startBody } from "./request";
import { SelectionFields } from "./selection-fields";
import { KeyFields, TableFields, useKeyColumns } from "./table-fields";
import { ReplayWarning, TargetFields } from "./target-fields";

type StartReplayRequest = components["schemas"]["StartReplayRequest"];
type ReplayPreview = components["schemas"]["ReplayPreview"];
type ReplayView = components["schemas"]["ReplayView"];

interface Request {
  body: string;
  pipeline: string;
}

/**
 * What came of the form as it was then: it is shown only while the form is still that one. A
 * preview keeps the request it was made from, without `dry_run`, which is what a start sends.
 */
type Result = { form: Form } & (
  | { kind: "preview"; preview: ReplayPreview; start: Request }
  | { kind: "invalid"; message: string }
  | { kind: "failed"; error: unknown; ofStart?: boolean }
  /** A start whose answer says nothing about whether the replay was made. */
  | { kind: "unknown"; error: unknown }
);

const trimmed = (error: unknown) =>
  error instanceof ApiProblem && error.code === "replay_range_trimmed"
    ? error
    : null;

/** Whether a failed start may have created the replay all the same. */
const outcomeUnknown = (error: unknown) =>
  !(error instanceof ApiProblem) || error.status >= 500;

/** Sends `body` as it is: the keys in it are the operator's own text. */
async function post({ pipeline, body }: Request) {
  return unwrap(
    await api.POST("/api/v1/pipelines/{pipeline}/replays", {
      params: { path: { pipeline } },
      body: body as unknown as StartReplayRequest,
      bodySerializer: (text) => text as unknown as string,
    })
  );
}

/**
 * Starts a replay (operator). It always previews first: "Start replay" sends what the preview
 * shown was made from, and any change drops the preview.
 */
export function StartReplayDialog({
  initialPipeline,
  onClose,
}: {
  initialPipeline?: string;
  onClose: () => void;
}) {
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const toast = useToast();
  const formId = useId();
  const pipelines = useQuery(pipelinesQuery).data;
  const [state, setState] = useState(() => emptyForm(initialPipeline ?? ""));
  const [result, setResult] = useState<Result | null>(null);
  const sending = useRef<boolean>(false);
  const pipelineId = state.pipeline || pipelines?.[0]?.id || "";
  const pipeline = pipelines?.find((p) => p.id === pipelineId);
  const keys = useKeyColumns(pipeline?.source ?? "", state);
  const columns = keys.columns?.map((c) => c.name) ?? null;
  // What came of a start stays on screen even if a field changed while it was sent.
  const ofStart =
    result?.kind === "unknown" || (result?.kind === "failed" && result.ofStart);
  const shown = result && (ofStart || result.form === state) ? result : null;

  const update = useCallback(
    (patch: Partial<Form>) =>
      setState((form) => ({ ...form, fromLogStart: false, ...patch })),
    []
  );

  const dryRun = useMutation({
    mutationFn: async (from: { dry: Request; start: Request; form: Form }) =>
      (await post(from.dry)) as unknown as ReplayPreview,
    onSuccess: (answer, { start: request, form }) =>
      setResult({ form, kind: "preview", preview: answer, start: request }),
    onError: (error, { form }) => setResult({ form, kind: "failed", error }),
  });
  const start = useMutation({
    mutationFn: async (from: { request: Request; form: Form }) =>
      (await post(from.request)) as unknown as ReplayView,
    onSuccess: async (replay) => {
      toast({ title: `Started ${replay.id}`, tone: "success" });
      onClose();
      await queryClient.invalidateQueries({ queryKey: ["replays"] });
      await navigate({
        to: "/replays/$replay",
        params: { replay: replay.id },
      });
    },
    onError: async (error, { form }) => {
      const unknown = outcomeUnknown(error);
      setResult(
        unknown
          ? { form, kind: "unknown", error }
          : { form, kind: "failed", error, ofStart: true }
      );
      // A toast too: the dialog may have been closed while this was sent.
      toast({
        title: unknown
          ? "The replay may have been created"
          : "Could not start the replay",
        description: unknown
          ? "Check the list of replays before trying again."
          : problemText(error),
        tone: "error",
      });
      await queryClient.invalidateQueries({ queryKey: ["replays"] });
    },
    onSettled: () => {
      sending.current = false;
    },
  });

  const preview = useCallback(
    (form: Form) => {
      const dry = startBody(form, columns, true);
      const real = startBody(form, columns, false);
      if ("problem" in dry || "problem" in real) {
        const message = "problem" in dry ? dry.problem : "";
        setResult({ form, kind: "invalid", message });
        return;
      }
      setResult(null);
      dryRun.mutate({
        dry: { pipeline: pipelineId, body: dry.body },
        start: { pipeline: pipelineId, body: real.body },
        form,
      });
    },
    [columns, dryRun, pipelineId]
  );
  const submit = useCallback(
    (event: FormEvent) => {
      event.preventDefault();
      preview(state);
    },
    [preview, state]
  );
  const replayLeft = useCallback(() => {
    const next = { ...state, fromLogStart: true };
    setState(next);
    preview(next);
  }, [preview, state]);
  const send = useCallback(() => {
    // A second click can arrive before the button shows that the first is in flight.
    if (sending.current || shown?.kind !== "preview") {
      return;
    }
    sending.current = true;
    start.mutate({ request: shown.start, form: shown.form });
  }, [shown, start]);

  const pickPipeline = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      setState((form) => ({
        ...emptyForm(event.target.value),
        mode: form.mode,
        since: form.since,
        sinceOffset: form.sinceOffset,
        until: form.until,
        untilOffset: form.untilOffset,
      })),
    []
  );
  const typeRate = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      update({ rate: event.target.value }),
    [update]
  );
  const close = useCallback(
    (open: boolean) => {
      if (!open) {
        onClose();
      }
    },
    [onClose]
  );
  const previewed = shown?.kind === "preview" ? shown.preview : null;

  return (
    <Dialog
      // Wider than a plain dialog: the preview and trimmed tables have four columns.
      className="w-[min(42rem,calc(100vw-2rem))]"
      description="Sends changes that are still in walle's log to the sink again. Preview first; nothing is created until you start."
      footer={
        <>
          <Button onClick={onClose}>Close</Button>
          <Button
            form={formId}
            pending={dryRun.isPending}
            type="submit"
            variant={previewed ? "secondary" : "primary"}
          >
            Preview
          </Button>
          {previewed ? (
            <Button onClick={send} pending={start.isPending} variant="primary">
              Start replay
            </Button>
          ) : null}
        </>
      }
      onOpenChange={close}
      open
      title="Start a replay"
    >
      <form
        className="flex flex-col gap-4"
        id={formId}
        noValidate
        onSubmit={submit}
      >
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor={`${formId}-pipeline`}>
            Pipeline
          </label>
          <select
            className={FIELD}
            id={`${formId}-pipeline`}
            onChange={pickPipeline}
            value={pipelineId}
          >
            {(pipelines ?? []).map((p) => (
              <option key={p.id} value={p.id}>
                {p.id}
              </option>
            ))}
          </select>
        </div>
        <SelectionFields form={state} idBase={formId} update={update} />
        <TableFields
          form={state}
          idBase={formId}
          key={pipelineId}
          known={keys.known}
          update={update}
        />
        <KeyFields form={state} idBase={formId} keys={keys} update={update} />
        <TargetFields
          form={{ ...state, pipeline: pipelineId }}
          idBase={formId}
          update={update}
        />
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor={`${formId}-rate`}>
            Rate (changes per second, optional)
          </label>
          <input
            autoComplete="off"
            className={`${FIELD} w-40`}
            id={`${formId}-rate`}
            inputMode="numeric"
            onChange={typeRate}
            value={state.rate}
          />
          <p className={HINT}>Empty is no limit.</p>
        </div>
        <ReplayWarning form={state} pipeline={pipeline} />
        <Outcome
          onClose={onClose}
          onReplayLeft={replayLeft}
          pipeline={pipelineId}
          result={shown}
        />
      </form>
    </Dialog>
  );
}

function Outcome({
  result,
  pipeline,
  onReplayLeft,
  onClose,
}: {
  result: Result | null;
  pipeline: string;
  onReplayLeft: () => void;
  onClose: () => void;
}) {
  if (!result) {
    return null;
  }
  if (result.kind === "preview") {
    return (
      <>
        {result.form.fromLogStart ? (
          <p className="text-lagging text-sm">
            Trimmed entries are left out: this replays only what is left.
          </p>
        ) : null}
        <PreviewResult preview={result.preview} />
      </>
    );
  }
  if (result.kind === "invalid") {
    return (
      <p className="text-failing text-sm" role="alert">
        {result.message}
      </p>
    );
  }
  if (result.kind === "unknown") {
    return (
      <div className="text-failing flex flex-col gap-1 text-sm" role="alert">
        <p>
          The replay may have been created: check the list of replays before
          trying again. It was not sent again.
        </p>
        <p>{problemText(result.error)}</p>
        <p>
          <Link
            className="underline"
            onClick={onClose}
            search={{ pipeline }}
            to="/replays"
          >
            Open the list of replays
          </Link>
        </p>
      </div>
    );
  }
  const gone = trimmed(result.error);
  if (gone?.partitions) {
    const { form } = result;
    return (
      <Trimmed
        detail={gone.detail ?? ""}
        onReplayLeft={onReplayLeft}
        partitions={gone.partitions}
        since={instant(form.since, form.sinceOffset, "since")?.utc}
      />
    );
  }
  return (
    <p className="text-failing text-sm" role="alert">
      {problemText(result.error)}
    </p>
  );
}
