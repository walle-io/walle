import { useEffect, useState } from "react";

const EMPTY: number[] = [];
const history = new Map<string, number[]>();
const lastStamp = new Map<string, number>();

/**
 * The last `max` samples (60 is 5 min at 5 s) of the rate `key`, kept in a module-level map so
 * they survive route changes but not a reload (D20). A `null` value is not a sample. `stamp`
 * (the query's `dataUpdatedAt`) records one sample per poll even when the value did not change.
 */
export function useRateHistory(
  key: string,
  value: number | null,
  max = 60,
  stamp?: number
): number[] {
  const [, setVersion] = useState(0);
  useEffect(() => {
    if (value === null) {
      return;
    }
    if (stamp !== undefined) {
      if (lastStamp.get(key) === stamp) {
        return;
      }
      lastStamp.set(key, stamp);
    }
    history.set(key, [...(history.get(key) ?? EMPTY), value].slice(-max));
    setVersion((v) => v + 1);
  }, [key, value, max, stamp]);
  return history.get(key) ?? EMPTY;
}

/** Forgets every sample; for tests. */
export function resetRateHistory() {
  history.clear();
  lastStamp.clear();
}

/**
 * Drops the history of every key absent from `liveKeys`, so removed pipelines and sources do not
 * linger for the life of the tab. `prefix` limits the sweep to one family of keys (e.g.
 * `pipeline:`), so the pipelines poll never drops the sources' samples.
 */
export function pruneRateHistory(liveKeys: Iterable<string>, prefix = "") {
  const live = new Set(liveKeys);
  for (const map of [history, lastStamp]) {
    for (const key of [...map.keys()]) {
      if (key.startsWith(prefix) && !live.has(key)) {
        map.delete(key);
      }
    }
  }
}
