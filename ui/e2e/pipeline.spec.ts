import { expect, insertOrders, test } from "./fixtures";

test("pause then resume", async ({ page, stacks }) => {
  const stack = await stacks.get("none");
  await page.goto(`${stack.baseURL}/pipelines/orders`);
  await expect(
    page.getByRole("heading", { name: "orders", level: 1 })
  ).toBeVisible();

  try {
    await page.getByRole("button", { name: "Pause" }).click();
    const dialog = page.getByRole("dialog", { name: "Pause orders?" });
    await dialog.getByLabel("Reason (optional)").fill("e2e maintenance");
    await dialog.getByRole("button", { name: "Pause", exact: true }).click();

    const paused = page.getByRole("status").filter({ hasText: /^Paused/u });
    await expect(paused).toContainText("e2e maintenance");
    await expect(page.getByRole("button", { name: "Resume" })).toBeVisible();

    // Rows arriving while paused show up as backlog.
    await expect(async () => {
      await insertOrders(stack, "paused", 3);
      await expect(paused).toContainText(/Backlog [1-9][\d,]* changes/u, {
        timeout: 4000,
      });
    }).toPass({ timeout: 60_000 });
    // The state badge turns to paused once the workers have observed it.
    await expect(page.getByText("paused", { exact: true }).first()).toBeVisible(
      { timeout: 30_000 }
    );

    await page.getByRole("button", { name: "Resume" }).click();
    await expect(page.getByRole("button", { name: "Pause" })).toBeVisible();
    await expect(paused).toHaveCount(0);
  } finally {
    await page.request.post(`${stack.baseURL}/api/v1/pipelines/orders/resume`, {
      data: {},
    });
  }
});
