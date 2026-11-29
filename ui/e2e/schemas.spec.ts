import { expect, insertOrders, test } from "./fixtures";

test("shows a new version after ALTER TABLE", async ({ page, stacks }) => {
  const stack = await stacks.get("none");
  await insertOrders(stack, "schema-before");
  await page.goto(`${stack.baseURL}/sources/main/schemas`);
  await expect(
    page.getByRole("heading", { name: "Schemas of main", level: 1 })
  ).toBeVisible();
  await expect(
    page.getByRole("heading", { name: /^Version \d+$/u }).first()
  ).toBeVisible({ timeout: 60_000 });

  await stack.sql("alter table public.orders add column note text;");
  await stack.sql(
    "insert into public.orders (customer, total, note) values ('schema-after', 1, 'hello');"
  );
  // A version is recorded when its first change is read; the page does not poll.
  await expect(async () => {
    await page.reload();
    await expect(page.getByText("note").first()).toBeVisible({ timeout: 3000 });
  }).toPass({ timeout: 60_000 });
  const versions = await page
    .getByRole("heading", { name: /^Version \d+$/u })
    .count();
  expect(versions).toBeGreaterThanOrEqual(2);
});
