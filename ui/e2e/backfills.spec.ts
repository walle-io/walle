import { expect, test } from "./fixtures";

test("start and cancel a backfill of public.orders", async ({
  page,
  stacks,
}) => {
  const stack = await stacks.get("none");
  await page.goto(`${stack.baseURL}/backfills`);
  await expect(
    page.getByRole("heading", { name: "Backfills", level: 1 })
  ).toBeVisible();

  await page.getByRole("button", { name: "Start backfill" }).click();
  const dialog = page.getByRole("dialog", { name: "Start a backfill" });
  await dialog.getByLabel("Table").fill("public.orders");
  await dialog.getByRole("button", { name: "Add" }).click();
  await expect(
    dialog.getByRole("button", { name: "Remove public.orders" })
  ).toBeVisible();
  // Deliver to `orders` only: the failing pipeline would park every copied row.
  await dialog.getByRole("checkbox", { name: "orders", exact: true }).check();
  await dialog.getByRole("button", { name: "Start", exact: true }).click();
  await expect(
    page.getByText("Started 1 backfill", { exact: true })
  ).toBeVisible();

  const row = page
    .getByRole("row")
    .filter({ hasText: "public.orders" })
    .first();
  await expect(row).toBeVisible();
  await row.getByRole("button", { name: /^Cancel /u }).click();
  const confirm = page.getByRole("dialog", { name: /^Cancel .+\?$/u });
  await confirm.getByRole("button", { name: "Cancel backfill" }).click();
  await expect(page.getByText(/^Cancelled /u)).toBeVisible();

  // The reader acts on the cancel within its poll interval; the list refreshes every 10 s.
  await expect(async () => {
    await page.reload();
    await expect(
      page.getByRole("row").filter({ hasText: "public.orders" }).first()
    ).toContainText("cancelled", { timeout: 3000 });
  }).toPass({ timeout: 60_000 });
});
