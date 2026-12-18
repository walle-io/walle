import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../../api/schema.gen";
import { TryResults } from "./try-results";

const DELIVERED = /Delivered: 1 output$/u;
const FILTERED_WHY = /filtered by the function/u;
const FAILED_AT = /at python: boom/u;
const RETRY_WHY = /enrichment: db down/u;
const STAGED = /^Staged change 1 of /u;
const HINT = /set log\.retention\.keep/u;

type Response = components["schemas"]["DryRunResponse"];

const base = { from_log: 4, waited: 0, scanned: 9, hint: null };
// The generated schema types a JSON object as `Record<string, never>`.
const obj = (v: object) => v as Record<string, never>;
const change = obj({ op: "insert", table: "public.orders" });

describe("try results", () => {
  it("renders outcomes of each kind", () => {
    const result: Response = {
      ...base,
      samples: [
        {
          partition: 0,
          offset: 10,
          staged: [change],
          outcome: {
            kind: "delivered",
            outputs: [
              { change: obj({ id: 1 }), route: obj({ topic: "orders" }) },
            ],
          },
        },
        {
          partition: 0,
          offset: 11,
          staged: [change],
          outcome: { kind: "filtered", reason: "filtered by the function" },
        },
        {
          partition: 1,
          offset: 12,
          staged: [change],
          outcome: { kind: "failed", stage: "python", message: "boom" },
        },
        {
          partition: 1,
          offset: 13,
          staged: [],
          outcome: { kind: "would_retry", reason: "enrichment: db down" },
        },
      ],
    };
    render(<TryResults result={result} />);
    expect(screen.getByText(DELIVERED)).toBeTruthy();
    expect(screen.getByLabelText("Output 1 of 0:10")).toBeTruthy();
    expect(screen.getByLabelText("Route of output 1 of 0:10")).toBeTruthy();
    expect(screen.getByText("Filtered")).toBeTruthy();
    expect(screen.getByText(FILTERED_WHY)).toBeTruthy();
    expect(screen.getByText("Failed")).toBeTruthy();
    expect(screen.getByText(FAILED_AT)).toBeTruthy();
    expect(screen.getByText("Would retry")).toBeTruthy();
    expect(screen.getByText(RETRY_WHY)).toBeTruthy();
    expect(screen.getByText("Offset 12")).toBeTruthy();
    expect(screen.getAllByLabelText(STAGED)).toHaveLength(3);
  });

  it("shows the empty-log hint", () => {
    render(
      <TryResults
        result={{
          ...base,
          from_log: 0,
          samples: [],
          hint: "set log.retention.keep to keep delivered changes",
        }}
      />
    );
    expect(screen.getByText("No changes to try")).toBeTruthy();
    expect(screen.getByText(HINT)).toBeTruthy();
  });

  it("shows an unchanged output once, without a null route", () => {
    render(
      <TryResults
        result={{
          ...base,
          samples: [
            {
              partition: 0,
              offset: 1,
              staged: [change],
              outcome: {
                kind: "delivered",
                outputs: [{ change: obj({ ...change }), route: null }],
              },
            },
          ],
        }}
      />
    );
    expect(screen.getByText("Delivered: 1 output, unchanged")).toBeTruthy();
    expect(screen.queryByLabelText("Output 1 of 0:1")).toBeNull();
    expect(screen.queryByText("Route")).toBeNull();
    expect(screen.queryByText("null")).toBeNull();
  });

  it("shows only the outputs that differ from the staged change", () => {
    render(
      <TryResults
        result={{
          ...base,
          samples: [
            {
              partition: 0,
              offset: 2,
              staged: [change],
              outcome: {
                kind: "delivered",
                outputs: [
                  { change: obj({ ...change }), route: obj({ t: "a" }) },
                  { change: obj({ ...change, extra: 1 }), route: null },
                ],
              },
            },
          ],
        }}
      />
    );
    expect(screen.getByText("Delivered: 2 outputs")).toBeTruthy();
    expect(screen.getByText("Output 1: unchanged")).toBeTruthy();
    expect(screen.queryByLabelText("Output 1 of 0:2")).toBeNull();
    expect(screen.getByLabelText("Output 2 of 0:2")).toBeTruthy();
    expect(screen.getByLabelText("Route of output 1 of 0:2")).toBeTruthy();
    expect(screen.queryByLabelText("Route of output 2 of 0:2")).toBeNull();
  });
});
