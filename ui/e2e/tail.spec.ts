import { expect, insertOrders, signedIn, test } from "./fixtures";

test("shows an inserted row live", async ({ page, stacks }) => {
  const stack = await stacks.get("none");
  await page.goto(`${stack.baseURL}/pipelines/orders?tab=tail`);
  await expect(page.getByText("Streaming live")).toBeVisible();

  // The stream starts at the log's end when it opens, so keep inserting until one arrives.
  const events = page.getByRole("list", { name: "Events" });
  await expect(async () => {
    await insertOrders(stack, "tail-live");
    await expect(events).toBeVisible({ timeout: 3000 });
  }).toPass({ timeout: 60_000 });
  await events.getByRole("button", { name: "Show payload" }).first().click();
  await expect(events).toContainText("tail-live");
  await expect(events).toContainText("insert");
});

test("tail tab explains and makes no request", async ({ page, stacks }) => {
  const stack = await stacks.get("tokens");
  await signedIn(page, stack, "viewer");
  const tailRequests: string[] = [];
  page.on("request", (request) => {
    if (request.url().includes("/tail")) {
      tailRequests.push(request.url());
    }
  });

  await page.goto(`${stack.baseURL}/pipelines/orders?tab=tail`);
  await expect(
    page.getByRole("heading", { name: "orders", level: 1 })
  ).toBeVisible();
  // Without data:read there is no Tail tab, and the typed address shows the overview instead.
  await expect(page.getByRole("tab", { name: "Overview" })).toHaveAttribute(
    "aria-selected",
    "true"
  );
  await expect(page.getByRole("tab", { name: "Tail" })).toHaveCount(0);
  // The DLQ names the missing permission.
  await page.getByRole("tab", { name: "DLQ" }).click();
  await expect(page.getByRole("note")).toContainText("needs data:read");

  expect(tailRequests).toEqual([]);
});
