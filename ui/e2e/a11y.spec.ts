import AxeBuilder from "@axe-core/playwright";
import type { Page } from "@playwright/test";
import {
  expect,
  forBothThemes,
  insertOrders,
  signedIn,
  test,
} from "./fixtures";

/** One screen to check: where it is, whether it needs a session, and what shows it is ready. */
interface Screen {
  /** Clicks to reach the state under test (dialogs, drawers) once the page is ready. */
  open?: (page: Page) => Promise<void>;
  path: string;
  ready: (page: Page) => Promise<void>;
  signedIn: boolean;
  title: string;
}

const heading = (name: string | RegExp) => (page: Page) =>
  expect(page.getByRole("heading", { name, level: 1 })).toBeVisible();

const SCREENS: Screen[] = [
  {
    title: "overview",
    path: "/",
    signedIn: true,
    ready: async (page) => {
      await heading("Overview")(page);
      await expect(
        page.getByRole("link", { name: "failing", exact: true }).first()
      ).toBeVisible();
    },
  },
  {
    title: "pipeline",
    path: "/pipelines/orders",
    signedIn: true,
    ready: heading("orders"),
  },
  {
    title: "pipeline dlq",
    path: "/pipelines/failing?tab=dlq",
    signedIn: true,
    ready: async (page) => {
      await expect(
        page.getByRole("checkbox", { name: /^Select change \d+$/u }).first()
      ).toBeVisible();
    },
  },
  {
    title: "pipeline dlq details",
    path: "/pipelines/failing?tab=dlq",
    signedIn: true,
    ready: async (page) => {
      await expect(
        page.getByRole("button", { name: /^Details of change \d+$/u }).first()
      ).toBeVisible();
    },
    open: async (page) => {
      await page
        .getByRole("button", { name: /^Details of change \d+$/u })
        .first()
        .click();
      await expect(page.getByRole("dialog")).toBeVisible();
    },
  },
  {
    title: "pipeline tail",
    path: "/pipelines/orders?tab=tail",
    signedIn: true,
    ready: async (page) => {
      await expect(page.getByText("Streaming live")).toBeVisible();
    },
  },
  {
    title: "pause dialog",
    path: "/pipelines/orders",
    signedIn: true,
    ready: heading("orders"),
    open: async (page) => {
      await page.getByRole("button", { name: "Pause" }).click();
      await expect(
        page.getByRole("dialog", { name: "Pause orders?" })
      ).toBeVisible();
    },
  },
  {
    title: "backfills",
    path: "/backfills",
    signedIn: true,
    ready: heading("Backfills"),
  },
  {
    title: "start backfill dialog",
    path: "/backfills",
    signedIn: true,
    ready: heading("Backfills"),
    open: async (page) => {
      await page.getByRole("button", { name: "Start backfill" }).click();
      await expect(
        page.getByRole("dialog", { name: "Start a backfill" })
      ).toBeVisible();
    },
  },
  {
    title: "schemas",
    path: "/sources/main/schemas",
    signedIn: true,
    ready: heading("Schemas of main"),
  },
  {
    title: "not found",
    path: "/no-such-page",
    signedIn: true,
    ready: async (page) => {
      await expect(
        page.getByRole("heading", { name: "No page at this address" })
      ).toBeVisible();
    },
  },
  {
    title: "sign-in",
    path: "/sign-in",
    signedIn: false,
    ready: async (page) => {
      await expect(
        page.getByRole("button", { name: "Sign in with Dex" })
      ).toBeVisible();
      await expect(page.getByLabel("Token")).toBeVisible();
    },
  },
  {
    title: "signed out",
    path: "/signed-out",
    signedIn: false,
    ready: async (page) => {
      await expect(
        page.getByRole("heading", { name: "Signed out" })
      ).toBeVisible();
    },
  },
];

const WIDTHS = [
  { width: 1280, height: 900 },
  { width: 375, height: 812 },
];

test.beforeAll(async ({ stacks }) => {
  // The failing pipeline parks these, so its DLQ page has rows to check.
  const stack = await stacks.get("oidc");
  await insertOrders(stack, "a11y", 3);
});

async function seriousViolations(page: Page): Promise<string[]> {
  const { violations } = await new AxeBuilder({ page }).analyze();
  return violations
    .filter((v) => v.impact === "serious" || v.impact === "critical")
    .map(
      (v) =>
        `${v.impact} ${v.id}: ${v.help}\n${v.nodes
          .map((n) => `  ${n.target.join(" ")}  ${n.failureSummary ?? ""}`)
          .join("\n")}`
    );
}

for (const { width, height } of WIDTHS) {
  for (const screen of SCREENS) {
    test(`${screen.title} has no serious violations in both themes at ${width} px`, async ({
      page,
      stacks,
    }) => {
      const stack = await stacks.get("oidc");
      await page.setViewportSize({ width, height });
      if (screen.signedIn) {
        await signedIn(page, stack, "operator");
      }
      await forBothThemes(page, async (scheme) => {
        await page.goto(`${stack.baseURL}${screen.path}`);
        await screen.ready(page);
        await expect(page.locator('[aria-busy="true"]')).toHaveCount(0);
        await screen.open?.(page);

        expect(await seriousViolations(page), `axe, ${scheme} theme`).toEqual(
          []
        );
        const overflow = await page.evaluate(
          () => document.documentElement.scrollWidth - window.innerWidth
        );
        expect(
          overflow,
          `horizontal scroll, ${scheme} theme`
        ).toBeLessThanOrEqual(0);
      });
    });
  }
}

test("navigation drawer has no serious violations in both themes at 375 px", async ({
  page,
  stacks,
}) => {
  const stack = await stacks.get("oidc");
  await page.setViewportSize({ width: 375, height: 812 });
  await signedIn(page, stack, "operator");
  await forBothThemes(page, async (scheme) => {
    await page.goto(`${stack.baseURL}/`);
    await page.getByRole("button", { name: "Open navigation" }).click();
    const drawer = page.getByRole("dialog", { name: "Navigation" });
    await expect(drawer.getByRole("link", { name: "Backfills" })).toBeVisible();
    expect(await seriousViolations(page), `axe, ${scheme} theme`).toEqual([]);
  });
});

test("stacked cards keep each label clear of its value at 375 px", async ({
  page,
  stacks,
}) => {
  const stack = await stacks.get("oidc");
  await page.setViewportSize({ width: 375, height: 812 });
  await signedIn(page, stack, "operator");
  await page.goto(`${stack.baseURL}/`);
  await heading("Overview")(page);
  await expect(page.locator('[aria-busy="true"]')).toHaveCount(0);

  // The ::before label has no DOM box, so approximate it: its first line is the td's content
  // box, first grid column wide, one line tall, and it is always left-aligned. Every rendered
  // text box inside the card (one Range rect per text run, whatever the markup) must stay clear
  // of that label box and of every other text box. Markup-agnostic, so it catches overlaps
  // however the cell content is nested.
  const problems = await page.evaluate(() => {
    interface Box {
      name: string;
      r: DOMRect;
    }
    const hit = (a: DOMRect, b: DOMRect) =>
      a.left < b.right - 0.5 &&
      b.left < a.right - 0.5 &&
      a.top < b.bottom - 0.5 &&
      b.top < a.bottom - 0.5;
    const out: string[] = [];
    const cards = [...document.querySelectorAll("table.data-table tbody tr")];
    if (cards.length === 0) {
      return ["no stacked cards found"];
    }
    for (const [n, card] of cards.entries()) {
      const boxes: Box[] = [];
      for (const td of card.querySelectorAll<HTMLElement>("td")) {
        const label = td.dataset.label ?? "";
        const cs = getComputedStyle(td);
        const t = td.getBoundingClientRect();
        if (label) {
          const left = t.left + Number.parseFloat(cs.paddingLeft);
          const width = Number.parseFloat(
            cs.gridTemplateColumns.split(" ")[0] ?? "0"
          );
          const top = t.top + Number.parseFloat(cs.paddingTop);
          boxes.push({
            name: `${label} (label)`,
            r: new DOMRect(left, top, width, 20),
          });
        }
        const walker = document.createTreeWalker(td, NodeFilter.SHOW_TEXT);
        for (let node = walker.nextNode(); node; node = walker.nextNode()) {
          // Visually hidden text (.sr-only) is not drawn, so it cannot overlap.
          if (
            !node.textContent?.trim() ||
            node.parentElement?.closest(".sr-only")
          ) {
            continue;
          }
          const range = document.createRange();
          range.selectNodeContents(node);
          for (const r of range.getClientRects()) {
            if (r.width > 0 && r.height > 0) {
              boxes.push({
                name: `${label}: "${node.textContent.trim().slice(0, 20)}"`,
                r,
              });
            }
          }
        }
      }
      for (const [i, a] of boxes.entries()) {
        for (const b of boxes.slice(i + 1)) {
          if (hit(a.r, b.r)) {
            out.push(`card ${n}: ${a.name} overlaps ${b.name}`);
          }
        }
      }
    }
    return out;
  });
  expect(problems).toEqual([]);
});
