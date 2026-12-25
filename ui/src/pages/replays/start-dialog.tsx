import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import type { ChangeEvent, FormEvent } from "react";
import { useCallback, useEffect, useId, useRef, useState } from "react";
import { ApiProblem, api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { pipelinesQuery } from "../../app/queries";
import { Button } from "../../components/ui/button";
import { Dialog } from "../../components/ui/dialog";
import { problemText } from "../../components/ui/problem-text";
import { useToast } from "../../components/ui/toast";
import { FIELD, HINT, LABEL } from "./fields";
import { focusIt, PreviewResult, Trimmed } from "./preview";
import type { Built, Form } from "./request";
import { emptyForm, instant, openEnd, startBody } from "./request";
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
  | { kind: "preview"; preview: ReplayPreview; start: Request; sent: Built }
  | { kind: "invalid"; message: string }
  | { kind: "failed"; error: unknown }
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
 * A date field with a missing part has an empty value, which would read as "not given". Such a
 * field gets the focus, and the message about it is returned.
 */
function partlyFilled(form: HTMLFormElement | null): string | null {
  for (const [name, what] of [
    ["since", "start"],
    ["until", "end"],
  ]) {
    const input = form?.querySelector<HTMLInputElement>(
      `input[name="${name}"]`
    );
    if (input?.validity.badInput) {
      input.focus();
      return `Complete the ${what} time, or clear it.`;
    }
  }
  return null;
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
  const formElement = useRef<HTMLFormElement>(null);
  // Whether the dialog is still there when a start answers.
  const onScreen = useRef<boolean>(true);
  useEffect(() => {
    onScreen.current = true;
    return () => {
      onScreen.current = false;
    };
  }, []);
  const pipelineId = state.pipeline || pipelines?.[0]?.id || "";
  const pipeline = pipelines?.find((p) => p.id === pipelineId);
  const keys = useKeyColumns(pipeline?.source ?? "", state);
  // Of what came of an earlier form, only an unclear start is worth keeping.
  const shown =
    result && (result.kind === "unknown" || result.form === state)
      ? result
      : null;

  const update = useCallback(
    (patch: Partial<Form>) =>
      setState((form) => ({ ...form, fromLogStart: false, ...patch })),
    []
  );

  // `networkMode`: offline they fail at once. A queued start would be sent on reconnect.
  const dryRun = useMutation({
    networkMode: "always",
    mutationFn: async (from: {
      dry: Request;
      start: Request;
      sent: Built;
      form: Form;
    }) => (await post(from.dry)) as unknown as ReplayPreview,
    onSuccess: (answer, { start: request, sent, form }) =>
      setResult({
        form,
        kind: "preview",
        preview: answer,
        start: request,
        sent,
      }),
    onError: (error, { form }) => setResult({ form, kind: "failed", error }),
  });
  const start = useMutation({
    networkMode: "always",
    mutationFn: async (from: { request: Request; form: Form }) =>
      (await post(from.request)) as unknown as ReplayView,
    onSuccess: (replay) => {
      toast({ title: `Started ${replay.id}`, tone: "success" });
      queryClient.invalidateQueries({ queryKey: ["replays"] });
      // Someone who closed the dialog has moved on: leave them where they are.
      if (onScreen.current) {
        onClose();
        navigate({ to: "/replays/$replay", params: { replay: replay.id } });
      }
    },
    onError: (error, { form }) => {
      const unknown = outcomeUnknown(error);
      setResult({ form, kind: unknown ? "unknown" : "failed", error });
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
      queryClient.invalidateQueries({ queryKey: ["replays"] });
    },
    onSettled: () => {
      sending.current = false;
    },
  });

  const preview = useCallback(
    (from: Form) => {
      // Pin the pipeline: the preview is of this one, whatever the list shows first later.
      const form = from.pipeline ? from : { ...from, pipeline: pipelineId };
      if (form !== from) {
        setState(form);
      }
      const incomplete = partlyFilled(formElement.current);
      if (incomplete) {
        setResult({ form, kind: "invalid", message: incomplete });
        return;
      }
      const dry = startBody(form, keys, true);
      const real = startBody(form, keys, false);
      if ("problem" in dry || "problem" in real) {
        const message = "problem" in dry ? dry.problem : "";
        setResult({ form, kind: "invalid", message });
        return;
      }
      setResult(null);
      dryRun.mutate({
        dry: { pipeline: form.pipeline, body: dry.body },
        start: { pipeline: form.pipeline, body: real.body },
        sent: real,
        form,
      });
    },
    [keys, dryRun, pipelineId]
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
    // Typing part of a time changes no value, so the preview is still here.
    const incomplete = partlyFilled(formElement.current);
    if (incomplete) {
      setResult({ form: shown.form, kind: "invalid", message: incomplete });
      return;
    }
    sending.current = true;
    start.mutate({ request: shown.start, form: shown.form });
  }, [shown, start]);

  // Only the pipeline changes: nothing that was typed is dropped. The API refuses a table it
  // does not have, and the key fields refuse columns that are not the ones they were filled for.
  const pickPipeline = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      update({ pipeline: event.target.value }),
    [update]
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
        ref={formElement}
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
          form={state}
          idBase={formId}
          pipeline={pipeline}
          update={update}
        />
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor={`${formId}-rate`}>
            Rate (changes per second, optional)
          </label>
          <input
            aria-describedby={`${formId}-rate-hint`}
            autoComplete="off"
            className={`${FIELD} w-40`}
            id={`${formId}-rate`}
            inputMode="numeric"
            onChange={typeRate}
            value={state.rate}
          />
          <p className={HINT} id={`${formId}-rate-hint`}>
            Empty is no limit.
          </p>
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
      <PreviewResult
        open={openEnd(result.form)}
        preview={result.preview}
        sent={result.sent}
        whatIsLeft={result.form.fromLogStart}
      />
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
      <div
        className="text-failing flex flex-col gap-1 rounded-md text-sm"
        ref={focusIt}
        role="alert"
        tabIndex={-1}
      >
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
    <p
      className="text-failing rounded-md text-sm"
      ref={focusIt}
      role="alert"
      tabIndex={-1}
    >
      {problemText(result.error)}
    </p>
  );
}
