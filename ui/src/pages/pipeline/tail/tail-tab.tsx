import { Radio } from "lucide-react";
import { useCallback, useEffect, useRef, useState } from "react";
import { ApiProblem } from "../../../api/client";
import { hasDataRead } from "../../../auth/can";
import { useMe } from "../../../auth/me";
import { EmptyState } from "../../../components/ui/empty-state";
import type { TailParams } from "../../../lib/sse";
import { streamTail } from "../../../lib/sse";
import { TailControls } from "./tail-controls";
import type { TailItem } from "./tail-event-list";
import { TailEventList } from "./tail-event-list";

/** The ring size (D20): events kept, and events buffered while paused. */
export const RING = 500;
/** The stream is aborted when the page stays hidden this long. */
export const HIDDEN_ABORT_MS = 60_000;

type State =
  | { kind: "streaming" }
  | { kind: "ended" }
  | { kind: "closed" }
  | { kind: "stopped"; why: string }
  | { kind: "error"; message: string };

function describe(state: State): string {
  switch (state.kind) {
    case "streaming":
      return "Streaming live. Showing changes from now on, with no history.";
    case "ended":
      return "The stream ended. Apply to start a new one.";
    case "closed":
      return "The stream closed. Apply to start a new one.";
    case "stopped":
      return state.why;
    case "error":
      return state.message;
    default:
      return "";
  }
}

function errorMessage(error: unknown): string {
  if (error instanceof ApiProblem && error.status === 429) {
    const wait = error.retryAfter ? ` Retry after ${error.retryAfter} s.` : "";
    return `Too many tail streams are open (the server's limit); close one and try again.${wait}`;
  }
  return error instanceof ApiProblem
    ? error.message
    : "The stream failed. Apply to try again.";
}

function useTail(pipeline: string, enabled: boolean) {
  const [items, setItems] = useState<TailItem[]>([]);
  const [state, setState] = useState<State>({ kind: "streaming" });
  const [paused, setPaused] = useState(false);
  const [buffered, setBuffered] = useState(0);
  const ctlRef = useRef<AbortController | null>(null);
  const pausedRef = useRef<boolean>(false);
  const bufferRef = useRef<TailItem[]>([]);
  const keyRef = useRef(0);

  /** Moves the paused buffer into the ring (newest first) and unpauses. */
  const flush = useCallback((extra: TailItem[] = []) => {
    const flushed = [...bufferRef.current, ...extra].toReversed();
    pausedRef.current = false;
    bufferRef.current = [];
    setBuffered(0);
    setPaused(false);
    setItems((prev) => [...flushed, ...prev].slice(0, RING));
  }, []);

  const stop = useCallback(
    (next: State) => {
      flush();
      ctlRef.current?.abort();
      ctlRef.current = null;
      setState(next);
    },
    [flush]
  );

  const start = useCallback(
    (params: TailParams) => {
      ctlRef.current?.abort();
      const ctl = new AbortController();
      ctlRef.current = ctl;
      const live = () => ctlRef.current === ctl;
      pausedRef.current = false;
      bufferRef.current = [];
      setPaused(false);
      setBuffered(0);
      setItems([]);
      setState({ kind: "streaming" });
      streamTail(
        pipeline,
        params,
        (event) => {
          if (!live()) {
            return;
          }
          keyRef.current += 1;
          const item = { key: keyRef.current, event };
          if (event.type === "end") {
            setState({ kind: "ended" });
            flush([item]);
          } else if (pausedRef.current) {
            bufferRef.current = [...bufferRef.current, item].slice(-RING);
            setBuffered(bufferRef.current.length);
          } else {
            setItems((prev) => [item, ...prev].slice(0, RING));
          }
        },
        ctl.signal
      )
        .then(() => {
          if (live()) {
            flush();
            setState((s) => (s.kind === "ended" ? s : { kind: "closed" }));
          }
        })
        .catch((error: unknown) => {
          if (live()) {
            flush();
            setState({ kind: "error", message: errorMessage(error) });
          }
        });
    },
    [pipeline, flush]
  );

  const togglePause = useCallback(() => {
    if (pausedRef.current) {
      flush();
    } else {
      pausedRef.current = true;
      setPaused(true);
    }
  }, [flush]);

  useEffect(() => {
    if (!enabled) {
      return;
    }
    start({});
    let timer: ReturnType<typeof setTimeout> | undefined;
    const onVisibility = () => {
      clearTimeout(timer);
      if (document.visibilityState === "hidden") {
        timer = setTimeout(
          () =>
            stop({
              kind: "stopped",
              why: "Stopped: the page was hidden for over a minute. Apply to start again.",
            }),
          HIDDEN_ABORT_MS
        );
      }
    };
    document.addEventListener("visibilitychange", onVisibility);
    return () => {
      document.removeEventListener("visibilitychange", onVisibility);
      clearTimeout(timer);
      ctlRef.current?.abort();
      ctlRef.current = null;
    };
  }, [enabled, start, stop]);

  return { items, state, paused, buffered, start, stop, togglePause };
}

/** The live tail of one pipeline over SSE. Opens nothing without `data:read`. */
export function TailTab({ pipeline }: { pipeline: string }) {
  const allowed = hasDataRead(useMe().data);
  const tail = useTail(pipeline, allowed);
  const stopByUser = useCallback(
    () => tail.stop({ kind: "stopped", why: "Stopped. Apply to start again." }),
    [tail]
  );

  if (!allowed) {
    return (
      <EmptyState icon={Radio} title="The live tail needs data:read">
        It shows row contents, so it is limited to principals with the data:read
        permission.
      </EmptyState>
    );
  }
  const streaming = tail.state.kind === "streaming";
  return (
    <div className="flex flex-col gap-3">
      <TailControls
        buffered={tail.buffered}
        onApply={tail.start}
        onStop={stopByUser}
        onTogglePause={tail.togglePause}
        paused={tail.paused}
        streaming={streaming}
      />
      <p
        aria-live="polite"
        className={
          tail.state.kind === "error"
            ? "text-failing text-sm"
            : "text-muted text-sm"
        }
      >
        {describe(tail.state)}
      </p>
      {tail.items.length > 0 ? <TailEventList items={tail.items} /> : null}
    </div>
  );
}
