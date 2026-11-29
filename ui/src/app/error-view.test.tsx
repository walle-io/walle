import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { ApiProblem } from "../api/client";
import { renderApp, renderInRouter } from "../test/render-app";
import { ErrorView } from "./error-view";

const noop = () => undefined;

describe("ErrorView", () => {
  it("401 navigates to /sign-in with return_to", async () => {
    const { router } = await renderApp({
      path: "/pipelines/orders?tab=dlq",
      me: undefined,
    });
    await screen.findByRole("heading", { name: "Sign in" });
    expect(router.state.location.pathname).toBe("/sign-in");
    expect(router.state.location.search).toEqual({
      return_to: "/pipelines/orders?tab=dlq",
    });
  });

  it("shows the problem title and request id", async () => {
    const user = userEvent.setup();
    const reset = vi.fn();
    const problem = new ApiProblem({
      status: 503,
      title: "Service Unavailable",
      detail: "the log store is not reachable",
      requestId: "req-7f3a",
    });
    await renderInRouter(<ErrorView error={problem} reset={reset} />);
    expect(
      screen.getByRole("heading", { name: "Service Unavailable" })
    ).toBeInTheDocument();
    expect(
      screen.getByText("the log store is not reachable")
    ).toBeInTheDocument();
    expect(screen.getByText("req-7f3a")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Try again" }));
    expect(reset).toHaveBeenCalledOnce();
  });

  it("names a missing role on 403", async () => {
    const problem = new ApiProblem({ status: 403, title: "Forbidden" });
    await renderInRouter(<ErrorView error={problem} reset={noop} />);
    expect(
      screen.getByRole("heading", { name: "Not allowed" })
    ).toBeInTheDocument();
  });

  it("shows a plain error without a request id", async () => {
    await renderInRouter(
      <ErrorView error={new Error("chunk failed to load")} reset={noop} />
    );
    expect(
      screen.getByRole("heading", { name: "Something went wrong" })
    ).toBeInTheDocument();
    expect(screen.getByText("chunk failed to load")).toBeInTheDocument();
  });
});
