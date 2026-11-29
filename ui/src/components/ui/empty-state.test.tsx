import { render, screen } from "@testing-library/react";
import { Inbox } from "lucide-react";
import { describe, expect, it } from "vitest";
import { Button } from "./button";
import { Card } from "./card";
import { EmptyState } from "./empty-state";
import { Skeleton } from "./skeleton";

describe("panels", () => {
  it("an empty state teaches and offers the next step", () => {
    render(
      <EmptyState
        action={<Button>Start a backfill</Button>}
        icon={Inbox}
        title="No backfills yet"
      >
        A backfill copies existing rows of a table into its pipelines.
      </EmptyState>
    );
    expect(
      screen.getByRole("heading", { name: "No backfills yet" })
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Start a backfill" })
    ).toBeInTheDocument();
  });

  it("a card titles its section", () => {
    render(<Card title="Workers">two ready</Card>);
    expect(screen.getByRole("region", { name: "Workers" })).toHaveTextContent(
      "two ready"
    );
  });

  it("a skeleton is hidden from assistive technology", () => {
    const { container } = render(<Skeleton className="h-4" />);
    expect(container.firstElementChild).toHaveAttribute("aria-hidden", "true");
  });
});
