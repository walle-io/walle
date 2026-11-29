import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import {
  pruneRateHistory,
  resetRateHistory,
  useRateHistory,
} from "./use-rate-history";

beforeEach(() => {
  resetRateHistory();
});

describe("useRateHistory", () => {
  it("keeps the last max samples and skips null", () => {
    const { result, rerender } = renderHook(
      ({ v, s }: { v: number | null; s: number }) =>
        useRateHistory("k", v, 3, s),
      { initialProps: { v: 1 as number | null, s: 1 } }
    );
    for (const [i, v] of [2, null, 3, 4].entries()) {
      act(() => rerender({ v, s: i + 2 }));
    }
    expect(result.current).toEqual([2, 3, 4]);
  });

  it("survives an unmount within the same page load", () => {
    const first = renderHook(() => useRateHistory("k", 5, 60, 1));
    first.unmount();
    const second = renderHook(() => useRateHistory("k", null, 60, 2));
    expect(second.result.current).toEqual([5]);
  });

  it("prunes keys absent from the latest poll and keeps the rest", () => {
    renderHook(() => useRateHistory("pipeline:a", 1, 60, 1));
    renderHook(() => useRateHistory("pipeline:b", 2, 60, 1));
    renderHook(() => useRateHistory("source:s", 3, 60, 1));
    pruneRateHistory(["pipeline:a"], "pipeline:");
    expect(
      renderHook(() => useRateHistory("pipeline:a", null)).result.current
    ).toEqual([1]);
    expect(
      renderHook(() => useRateHistory("pipeline:b", null)).result.current
    ).toEqual([]);
    expect(
      renderHook(() => useRateHistory("source:s", null)).result.current
    ).toEqual([3]);
  });
});
