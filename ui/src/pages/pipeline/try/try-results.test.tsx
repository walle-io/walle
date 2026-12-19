import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { components } from "../../../api/schema.gen";
import { TryResults } from "./try-results";

const DELIVERED = /Delivered: 1 output$/u;
const FILTERED_WHY = /filtered by the function/u;
const FAILED_AT = /at python: boom/u;
const RETRY_WHY = /enrichment: db down/u;
const STAGED = /^Staged change 1 of /u;
const RAW_TAG = /"t":/u;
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

  describe("compact change view", () => {
    const cols = {
      a_int: { t: "int", v: 1002 },
      b_text: { t: "text", v: "billing" },
      c_null: { t: "null" },
      d_jnull: { t: "json", v: null },
      e_json: { t: "json", v: { k: [1, 2] } },
      f_inf: { t: "float", v: "Infinity" },
      g_ninf: { t: "decimal", v: "-Infinity" },
      h_nan: { t: "float", v: "NaN" },
      i_day: { t: "time", v: 86_400_000_000 },
      j_tz: { t: "time_tz", v: { micros: 86_400_000_000, offset_secs: 7200 } },
      k_ts: { t: "timestamp", v: 1_700_000_000_123_456 },
      l_tsinf: { t: "timestamp_tz", v: "-infinity" },
      m_date: { t: "date", v: 19_000 },
      n_dinf: { t: "date", v: "infinity" },
      o_time: { t: "time", v: 3_723_000_000 },
      p_bool: { t: "bool", v: true },
      q_bytes: { t: "bytes", v: "AAEC" },
      r_arr: { t: "array", v: [{ t: "int", v: 1 }, { t: "null" }] },
      s_empty: { t: "text", v: "" },
      t_long: { t: "text", v: "x".repeat(200) },
    };
    const one = (value: object): Response => ({
      ...base,
      samples: [
        {
          partition: 0,
          offset: 5,
          staged: [obj(value)],
          outcome: { kind: "filtered", reason: "r" },
        },
      ],
    });
    const rowOf = (name: string) =>
      screen.getByRole("rowheader", { name }).closest("tr") as HTMLElement;

    it("shows one row per column: name, value, type", () => {
      render(<TryResults result={one({ op: "insert", after: cols })} />);
      const row = within(rowOf("a_int"));
      expect(row.getByText("1002")).toBeTruthy();
      expect(row.getByText("int")).toBeTruthy();
      expect(within(rowOf("b_text")).getByText("billing")).toBeTruthy();
      expect(within(rowOf("p_bool")).getByText("true")).toBeTruthy();
      expect(within(rowOf("q_bytes")).getByText("AAEC")).toBeTruthy();
      expect(within(rowOf("e_json")).getByText('{"k":[1,2]}')).toBeTruthy();
      expect(within(rowOf("r_arr")).getByText("[1, NULL]")).toBeTruthy();
      expect(within(rowOf("m_date")).getByText("2022-01-08")).toBeTruthy();
      expect(within(rowOf("o_time")).getByText("01:02:03")).toBeTruthy();
      expect(
        within(rowOf("k_ts")).getByText("2023-11-14 22:13:20.123456")
      ).toBeTruthy();
      expect(screen.getByText("insert")).toBeTruthy();
      expect(screen.queryByText(RAW_TAG)).toBeNull();
    });

    it("shows each sentinel and null as a label, not a string", () => {
      render(<TryResults result={one({ after: cols })} />);
      expect(within(rowOf("c_null")).getByText("NULL")).toBeTruthy();
      expect(within(rowOf("d_jnull")).getByText("JSON_NULL")).toBeTruthy();
      expect(within(rowOf("f_inf")).getByText("INFINITY")).toBeTruthy();
      expect(within(rowOf("g_ninf")).getByText("-INFINITY")).toBeTruthy();
      expect(within(rowOf("h_nan")).getByText("NaN")).toBeTruthy();
      expect(within(rowOf("i_day")).getByText("END_OF_DAY")).toBeTruthy();
      expect(within(rowOf("j_tz")).getByText("END_OF_DAY+02:00")).toBeTruthy();
      expect(within(rowOf("l_tsinf")).getByText("-INFINITY")).toBeTruthy();
      expect(within(rowOf("n_dinf")).getByText("INFINITY")).toBeTruthy();
      expect(within(rowOf("s_empty")).getByText("empty")).toBeTruthy();
      // A text value spelling a sentinel is still just text, in the value font.
      render(
        <TryResults
          result={one({ after: { w: { t: "text", v: "INFINITY" } } })}
        />
      );
      const text = screen.getByText("INFINITY", { selector: "span.truncate" });
      expect(text.className).toContain("truncate");
    });

    it("truncates a long value and keeps the whole one in the title", () => {
      render(<TryResults result={one({ after: cols })} />);
      const cell = within(rowOf("t_long")).getByTitle("x".repeat(200));
      expect(cell.textContent).toBe(`${"x".repeat(80)}…`);
    });

    it("toggles the exact raw JSON per card", () => {
      const sample = (offset: number) => ({
        partition: 0,
        offset,
        staged: [obj({ after: { id: { t: "int", v: 7 } } })],
        outcome: { kind: "filtered" as const, reason: "r" },
      });
      render(
        <TryResults result={{ ...base, samples: [sample(1), sample(2)] }} />
      );
      const buttons = screen.getAllByRole("button", { name: "Raw JSON" });
      expect(buttons).toHaveLength(2);
      expect(buttons[0]?.getAttribute("aria-pressed")).toBe("false");
      fireEvent.click(buttons[0] as HTMLElement);
      expect(buttons[0]?.getAttribute("aria-pressed")).toBe("true");
      const first = screen.getByLabelText("Staged change 1 of 0:1");
      expect(first.textContent).toContain('"t": "int"');
      expect(first.textContent).toContain('"v": 7');
      // The other card still shows rows.
      const second = screen.getByLabelText("Staged change 1 of 0:2");
      expect(second.textContent).not.toContain('"t"');
      fireEvent.click(buttons[0] as HTMLElement);
      expect(
        screen.getByLabelText("Staged change 1 of 0:1").textContent
      ).not.toContain('"t"');
    });
  });
});
