import { expect, signedIn, signInWithDex, test } from "./fixtures";

test("oidc_sign_in_lands_signed_in", async ({ page, stacks }) => {
  const stack = await stacks.get("oidc");
  // Review Focus 2: the callback is a `Strict`-cookie flow; the first page after it must already
  // be signed in, not bounced to /sign-in once.
  const visited = await signInWithDex(
    page,
    stack,
    "alice",
    "/pipelines/orders?tab=dlq"
  );
  await expect(
    page.getByRole("button", { name: /Account menu/u })
  ).toBeVisible();
  await expect(page).toHaveURL(/\/pipelines\/orders\?tab=dlq$/u);
  await expect(
    page.getByRole("heading", { name: "orders", level: 1 })
  ).toBeVisible();

  const callback = visited.findIndex((url) => url.includes("/auth/callback"));
  expect(
    callback,
    `the callback was visited: ${visited.join(" > ")}`
  ).toBeGreaterThan(-1);
  const after = visited.slice(callback);
  expect(
    after.filter((url) => url.includes("/sign-in")),
    `navigations after the callback: ${after.join(" > ")}`
  ).toEqual([]);

  await page.getByRole("button", { name: /Account menu/u }).click();
  const account = page.getByRole("region", { name: "Account" });
  await expect(account).toContainText("alice@example.com");
  await expect(account).toContainText("operator");
});

test("oidc sign-out goes through Dex logout to /signed-out", async ({
  page,
  stacks,
}) => {
  const stack = await stacks.get("oidc");
  const visited = await signInWithDex(page, stack, "alice");
  await page.getByRole("button", { name: /Account menu/u }).click();
  await page.getByRole("button", { name: "Sign out" }).click();

  await expect(page).toHaveURL(`${stack.baseURL}/signed-out`);
  await expect(page.getByRole("heading", { name: "Signed out" })).toBeVisible();
  const issuer = stack.dex?.issuer ?? "";
  expect(
    visited.some(
      (url) => url.startsWith(`${issuer}/`) && url.includes("logout")
    ),
    `Dex's logout was visited: ${visited.join(" > ")}`
  ).toBe(true);

  // The session is gone: the app asks to sign in again.
  await page.goto(`${stack.baseURL}/`);
  await expect(page).toHaveURL(/\/sign-in/u);
});

test("oidc user without a role is refused", async ({ page, stacks }) => {
  const stack = await stacks.get("oidc");
  await signInWithDex(page, stack, "bob");
  await expect(page).toHaveURL(/\/sign-in\?.*error=no_role/u);
  await expect(page.getByRole("alert")).toContainText("no role");
});

test("token sign-in and sign-out", async ({ page, stacks }) => {
  const stack = await stacks.get("tokens");
  await page.goto(`${stack.baseURL}/pipelines/orders`);
  await expect(page).toHaveURL(/\/sign-in\?return_to=/u);
  await expect(page.getByRole("heading", { name: "Sign in" })).toBeVisible();

  await page.getByLabel("Token").fill("walle.operator.not-the-token");
  await page.getByRole("button", { name: "Sign in with token" }).click();
  await expect(page.getByRole("alert")).toContainText("Token not accepted");

  await page.getByLabel("Token").fill(stack.tokens.operator ?? "");
  await page.getByRole("button", { name: "Sign in with token" }).click();
  await expect(page).toHaveURL(`${stack.baseURL}/pipelines/orders`);
  await page.getByRole("button", { name: /Account menu/u }).click();
  await expect(page.getByRole("region", { name: "Account" })).toContainText(
    "operator"
  );

  await page.getByRole("button", { name: "Sign out" }).click();
  await expect(page).toHaveURL(`${stack.baseURL}/signed-out`);
  await page.goto(`${stack.baseURL}/`);
  await expect(page).toHaveURL(/\/sign-in/u);
});

test("none mode needs no sign-in", async ({ page, stacks }) => {
  const stack = await stacks.get("none");
  await page.goto(`${stack.baseURL}/`);
  await expect(
    page.getByRole("heading", { name: "Overview", level: 1 })
  ).toBeVisible();
  await expect(page.getByText("local access (no auth)")).toBeVisible();
  await expect(page).toHaveURL(`${stack.baseURL}/`);
  await page.goto(`${stack.baseURL}/sign-in`);
  await expect(page.getByText("does not use a sign-in page")).toBeVisible();
});

test("viewer sees disabled pause with tooltip", async ({ page, stacks }) => {
  const stack = await stacks.get("tokens");
  await signedIn(page, stack, "viewer");
  await page.goto(`${stack.baseURL}/pipelines/orders`);
  const pause = page.getByRole("button", { name: "Pause" });
  await expect(pause).toHaveAttribute("aria-disabled", "true");
  await pause.hover();
  await expect(page.getByRole("tooltip")).toContainText(
    "Needs the operator role"
  );
  // Activating it does nothing.
  await pause.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog")).toHaveCount(0);
});
