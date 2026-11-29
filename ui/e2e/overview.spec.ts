import { expect, insertOrders, test } from "./fixtures";

test("shows the pipelines and sources with rates after inserting rows", async ({
  page,
  stacks,
}) => {
  const stack = await stacks.get("none");
  await page.goto(`${stack.baseURL}/`);
  await expect(
    page.getByRole("heading", { name: "Overview", level: 1 })
  ).toBeVisible();

  const row = (id: string) =>
    page
      .getByRole("row")
      .filter({ has: page.getByRole("link", { name: id, exact: true }) });
  await expect(row("orders")).toBeVisible();
  await expect(row("failing")).toBeVisible();
  const source = page
    .getByRole("heading", { name: "Sources" })
    .locator("..")
    .getByRole("link", { name: "main", exact: true });
  await expect(source).toBeVisible();

  // Rates are not known until a poll sees traffic: keep inserting until both show a number.
  const delivered = row("orders").getByRole("cell").nth(3);
  const read = page.getByText("Changes read").locator("..");
  await expect(async () => {
    await insertOrders(stack, "overview", 5);
    await expect(delivered).toHaveText(/\d\/s$/u, { timeout: 4000 });
    await expect(read).toContainText(/\d\/s/u, { timeout: 4000 });
  }).toPass({ timeout: 90_000 });
});
