// The Reference topic's pages, for the bar under the header on each of them (Header.astro for the
// docs pages, src/pages/reference/api/index.astro for the Scalar page).
import { groupIcon, pageIcon } from "./icons";

const base = import.meta.env.BASE_URL.replace(/\/$/u, "");

export function referencePages(pathname: string) {
  return [
    {
      label: "Configuration",
      path: "reference/configuration",
      icon: groupIcon("Configuration"),
    },
    { label: "CLI", path: "reference/cli", icon: groupIcon("CLI") },
    { label: "API", path: "reference/api", icon: pageIcon("reference/api") },
  ].map((page) => {
    const href = `${base}/${page.path}/`;
    return { ...page, href, current: pathname.startsWith(href) };
  });
}
