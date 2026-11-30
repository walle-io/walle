// @ts-check
import { existsSync } from "node:fs";
import starlight from "@astrojs/starlight";
import { defineConfig } from "astro/config";
import starlightLinksValidator from "starlight-links-validator";
import starlightOpenAPI, { openAPISidebarGroups } from "starlight-openapi";
import starlightSidebarTopics from "starlight-sidebar-topics";
import starlightThemeBlack from "starlight-theme-black";
import promql from "./src/lib/promql.mjs";
import walleTheme from "./src/lib/walle-theme.mjs";

const API_BASE = "/walle/reference/api/";
// The quickstart's "open the web UI" link points at the reader's own machine.
const LOCAL_LINKS = new Set(["http://localhost:8464"]);

// starlight-links-validator only knows content pages, not the routes starlight-openapi injects
// (D10). It runs after the build has written dist/, so a link under the API base is accepted only
// when that page was generated; a link to an operation that does not exist still fails the build.
const excludeLink = ({ link }) => {
  if (LOCAL_LINKS.has(link)) {
    return true;
  }
  const [path = ""] = link.split("#");
  if (!path.startsWith(API_BASE)) {
    return false;
  }
  const page = new URL(
    `./dist/${path.slice("/walle/".length)}index.html`,
    import.meta.url
  );
  return path.endsWith("/") && existsSync(page);
};

// One sidebar group per content directory, filled by later docs tasks.
const group = (label, directory) => ({
  label,
  items: [{ autogenerate: { directory } }],
});

export default defineConfig({
  site: "https://walle-io.github.io",
  base: "/walle",
  trailingSlash: "always",
  integrations: [
    starlight({
      title: "walle",
      favicon: "/favicon.svg",
      logo: {
        light: "./src/assets/brand/mark-light.svg",
        dark: "./src/assets/brand/mark-dark.svg",
      },
      plugins: [
        starlightThemeBlack({
          // "Copy page" only: no links that send the page to external chat services.
          docs: {
            showMarkdownActions: {
              agents: {
                chatgpt: false,
                v0: false,
                claude: false,
                scira: false,
              },
            },
          },
        }),
        starlightSidebarTopics(
          [
            {
              label: "Docs",
              link: "/getting-started/quickstart/",
              icon: "open-book",
              items: [
                group("Getting started", "getting-started"),
                group("Concepts", "concepts"),
                group("Sources", "sources"),
                group("Sinks", "sinks"),
                group("Deployment", "deployment"),
                group("Operations", "operations"),
                {
                  label: "Project",
                  items: [
                    { label: "Known limitations", slug: "limitations" },
                    { label: "Security", slug: "security" },
                    { label: "FAQ", slug: "faq" },
                    { label: "Design", slug: "design" },
                  ],
                },
              ],
            },
            {
              id: "reference",
              label: "Reference",
              link: "/reference/configuration/",
              icon: "information",
              items: [
                {
                  label: "Reference",
                  items: [
                    { label: "Configuration", slug: "reference/configuration" },
                    { label: "CLI", slug: "reference/cli" },
                  ],
                },
                ...openAPISidebarGroups,
              ],
            },
            {
              label: "Changelog",
              link: "/changelog/",
              icon: "list-format",
              items: [
                {
                  label: "Changelog",
                  items: [{ label: "All changes", slug: "changelog" }],
                },
              ],
            },
          ],
          {
            // The landing page is a splash page with no sidebar.
            exclude: ["/"],
            topics: { reference: ["/reference/api", "/reference/api/**/*"] },
          }
        ),
        walleTheme(),
        starlightOpenAPI([
          {
            base: "reference/api",
            schema: "../openapi.json",
            // Short operation ids (list_pipelines) read better in the sidebar than full summaries.
            sidebar: {
              label: "API",
              collapsed: false,
              operations: { labels: "operationId" },
            },
          },
        ]),
        // Fails every build on a broken internal link or anchor (D10).
        starlightLinksValidator({ exclude: excludeLink }),
      ],
      social: [
        {
          icon: "github",
          label: "GitHub",
          href: "https://github.com/walle-io/walle",
        },
      ],
      editLink: {
        baseUrl: "https://github.com/walle-io/walle/edit/main/site/",
      },
      lastUpdated: true,
      customCss: [
        "@fontsource-variable/geist",
        "@fontsource-variable/geist-mono",
        "./src/styles/walle.css",
      ],
      expressiveCode: {
        themes: ["github-dark-default", "github-light"],
        shiki: { langs: [promql] },
        styleOverrides: {
          borderColor: "var(--border)",
          borderWidth: "1px",
          borderRadius: "var(--radius)",
          codeFontFamily: "var(--sl-font-mono)",
          codeFontSize: "0.8125rem",
          codeLineHeight: "1.7",
          codePaddingBlock: "0.875rem",
          codePaddingInline: "1rem",
          uiFontFamily: "var(--sl-font)",
          uiFontSize: "0.8125rem",
          frames: {
            editorTabBarBackground: "var(--code-titlebar)",
            terminalTitlebarBackground: "var(--code-titlebar)",
            editorTabBarBorderBottomColor: "var(--border)",
            terminalTitlebarBorderBottomColor: "var(--border)",
            editorActiveTabBackground: "var(--code-titlebar)",
            editorActiveTabIndicatorBottomColor: "transparent",
            editorActiveTabForeground: "var(--foreground)",
            terminalTitlebarForeground: "var(--muted-foreground)",
            terminalTitlebarDotsForeground: "var(--gray-5)",
            terminalTitlebarDotsOpacity: "0.6",
            inlineButtonBorder: "var(--border)",
            inlineButtonBackground: "var(--background)",
            inlineButtonForeground: "var(--muted-foreground)",
          },
        },
      },
    }),
  ],
});
