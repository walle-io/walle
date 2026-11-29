import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Table, TBody, Td, THead, Th, Tr } from "./table";

describe("Table", () => {
  it("labels each cell with its column for the stacked layout", () => {
    render(
      <Table>
        <THead>
          <Tr>
            <Th>Partition</Th>
            <Th>Lag</Th>
          </Tr>
        </THead>
        <TBody>
          <Tr>
            <Td label="Partition">0</Td>
            <Td label="Lag" numeric>
              12
            </Td>
          </Tr>
        </TBody>
      </Table>
    );
    expect(screen.getByRole("columnheader", { name: "Lag" })).toHaveAttribute(
      "scope",
      "col"
    );
    const cell = screen.getByRole("cell", { name: "12" });
    expect(cell).toHaveAttribute("data-label", "Lag");
    expect(cell).toHaveClass("num", "text-right");
  });
});
