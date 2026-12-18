import {
  CSRF_HEADER,
  currentCsrfToken,
  handleUnauthorized,
  problemFrom,
} from "../api/client";

export interface SamplesParams {
  limit: number;
  op?: string;
  table?: string;
  wait_ms: number;
}

export interface SamplesFile {
  blob: Blob;
  /** Why the file is empty (`walle-hint`); only when it is. */
  hint?: string;
  /** Changes the export left out (`walle-skipped`). */
  skipped: number;
  /** Why the first one was left out, as its stage (`walle-skipped-reason`). */
  skippedReason?: string;
}

function samplesUrl(pipeline: string, params: SamplesParams): string {
  const query = new URLSearchParams({
    limit: String(params.limit),
    wait_ms: String(params.wait_ms),
  });
  if (params.table) {
    query.set("table", params.table);
  }
  if (params.op) {
    query.set("op", params.op);
  }
  return `/api/v1/pipelines/${encodeURIComponent(pipeline)}/samples?${query}`;
}

/**
 * Fetches a pipeline's samples (JSON Lines) with the session's credentials, so the answer's
 * `walle-skipped` header can be read before anything is saved. Rejects with `ApiProblem`.
 */
export async function fetchSamples(
  pipeline: string,
  params: SamplesParams,
  signal?: AbortSignal
): Promise<SamplesFile> {
  const headers: Record<string, string> = { Accept: "application/jsonl" };
  const token = currentCsrfToken();
  if (token) {
    headers[CSRF_HEADER] = token;
  }
  const response = await fetch(samplesUrl(pipeline, params), {
    headers,
    credentials: "same-origin",
    signal,
  });
  if (!response.ok) {
    if (response.status === 401) {
      handleUnauthorized();
    }
    const body: unknown = await response.json().catch(() => undefined);
    throw problemFrom(body, response);
  }
  const skipped = Number.parseInt(
    response.headers.get("walle-skipped") ?? "0",
    10
  );
  return {
    blob: await response.blob(),
    skipped: Number.isInteger(skipped) && skipped > 0 ? skipped : 0,
    skippedReason: response.headers.get("walle-skipped-reason") ?? undefined,
    hint: response.headers.get("walle-hint") ?? undefined,
  };
}

/** How long the object URL lives after the click: a browser may read it asynchronously. */
export const REVOKE_AFTER_MS = 1000;

/** Saves `blob` as `filename` through a temporary link. */
export function saveBlob(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), REVOKE_AFTER_MS);
}
