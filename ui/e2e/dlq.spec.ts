import type { APIRequestContext } from "@playwright/test";
import { expect, insertOrders, test } from "./fixtures";
import type { Stack } from "./stack";

/** The `failing` pipeline's webhook cannot be reached, so every change is parked dead. */
async function waitForParked(
  request: APIRequestContext,
  stack: Stack,
  atLeast: number
) {
  await expect
    .poll(
      async () => {
        const response = await request.get(
          `${stack.baseURL}/api/v1/pipelines/failing/dlq`
        );
        return ((await response.json()) as { items: unknown[] }).items.length;
      },
      { timeout: 60_000 }
    )
    .toBeGreaterThanOrEqual(atLeast);
}

test("retry and discard on the failing pipeline", async ({
  page,
  request,
  stacks,
}) => {
  const stack = await stacks.get("none");
  await insertOrders(stack, "dlq", 4);
  await waitForParked(request, stack, 4);

  await page.goto(`${stack.baseURL}/pipelines/failing?tab=dlq`);
  const rows = page.getByRole("checkbox", { name: /^Select change \d+$/u });
  await expect(rows.first()).toBeVisible();

  // Retry one change. The sink is still down, so it is parked again; the action itself succeeds.
  await rows.first().check();
  await page.getByRole("button", { name: "Retry selected (1)" }).click();
  const retry = page.getByRole("dialog", { name: "Retry selected changes?" });
  await expect(retry).toContainText("Retries 1 change now");
  await retry.getByRole("button", { name: "Retry", exact: true }).click();
  await expect(
    page.getByText("Retried 1 change", { exact: true })
  ).toBeVisible();

  // Discard one.
  await expect(rows.first()).toBeVisible();
  await rows.first().check();
  await page.getByRole("button", { name: "Discard selected (1)" }).click();
  const discard = page.getByRole("dialog", {
    name: "Discard selected changes?",
  });
  await discard.getByRole("button", { name: "Discard", exact: true }).click();
  await expect(
    page.getByText("Discarded 1 change", { exact: true })
  ).toBeVisible();

  // Details show the parked change (this stack grants data:read).
  await page
    .getByRole("button", { name: /^Details of change \d+$/u })
    .first()
    .click();
  await expect(page.getByRole("dialog")).toContainText("dlq");
});
