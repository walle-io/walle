import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { fakeFetch } from "../test/fake-fetch";
import { json, operator } from "../test/fixtures";
import { testQueryClient } from "../test/render-app";
import { useCan, useMe } from "./me";

function Probe() {
  const me = useMe();
  const canPause = useCan("POST /api/v1/pipelines/{pipeline}/pause");
  const canAudit = useCan("GET /api/v1/audit");
  return (
    <p>
      {me.data?.subject ?? "pending"} pause={String(canPause)} audit=
      {String(canAudit)}
    </p>
  );
}

describe("useMe", () => {
  it("fetches /me once and answers useCan from the permission table", async () => {
    const me = vi.fn(() => json(operator));
    vi.stubGlobal("fetch", fakeFetch({ "GET /api/v1/me": me }));
    render(
      <QueryClientProvider client={testQueryClient()}>
        <Probe />
        <Probe />
      </QueryClientProvider>
    );
    expect(screen.getAllByText("pending pause=false audit=false")).toHaveLength(
      2
    );
    expect(
      await screen.findAllByText("ada pause=true audit=false")
    ).toHaveLength(2);
    expect(me).toHaveBeenCalledOnce();
  });
});
