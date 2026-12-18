export const DEFAULT_LIMIT = 20;
export const MAX_LIMIT = 200;
export const DEFAULT_WAIT_S = 10;
export const MAX_WAIT_S = 20;

/** The form's fields as typed. */
export interface TryFields {
  limit: string;
  op: string;
  table: string;
  wait: string;
}

export const INITIAL_FIELDS: TryFields = {
  limit: String(DEFAULT_LIMIT),
  table: "",
  op: "",
  wait: String(DEFAULT_WAIT_S),
};

/** The filters of a request, validated and in the API's units. */
export interface TryParams {
  limit: number;
  op?: string;
  table?: string;
  wait_ms: number;
}

function clampInt(text: string, min: number, max: number, fallback: number) {
  const n = Number.parseInt(text, 10);
  return Number.isInteger(n) ? Math.min(max, Math.max(min, n)) : fallback;
}

/** Turns the typed fields into request parameters; out-of-range numbers are clamped. */
export function toParams(fields: TryFields): TryParams {
  return {
    limit: clampInt(fields.limit, 1, MAX_LIMIT, DEFAULT_LIMIT),
    table: fields.table.trim() || undefined,
    op: fields.op || undefined,
    wait_ms: clampInt(fields.wait, 0, MAX_WAIT_S, DEFAULT_WAIT_S) * 1000,
  };
}
