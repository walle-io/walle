// Sidebar entries for the reference pages: the configuration reference nests its keys (each `##`
// section with its `###` sub-keys), the CLI reference its commands (each `walle <command>` with
// its subcommands), and the API reference its operations by tag, from openapi.json. Built at build
// time from the pages' own headings and the schema, so they follow the generated content.

import { getEntry, render } from "astro:content";
import type { StarlightRouteData } from "@astrojs/starlight/route-data";
import openapi from "../../../openapi.json";

type Entry = StarlightRouteData["sidebar"][number];
type Link = Extract<Entry, { type: "link" }>;
interface Heading {
  depth: number;
  slug: string;
  text: string;
}

export const NESTED = new Set([
  "reference/configuration",
  "reference/cli",
  "reference/api",
]);

const link = (label: string, href: string, isCurrent = false): Entry => ({
  type: "link",
  label,
  href,
  isCurrent,
  badge: undefined,
  attrs: {},
});
const group = (label: string, entries: Entry[]): Entry => ({
  type: "group",
  label,
  entries,
  collapsed: true,
  badge: undefined,
});

const PARENT_SEP = /^(?:\[\])?\./u;
const WORDS = /\s+/u;

// "pipelines[].on_failure.limits" under "pipelines" reads as "on_failure.limits".
const under = (parent: string, text: string) =>
  text.startsWith(parent)
    ? text.slice(parent.length).replace(PARENT_SEP, "") || text
    : text;

function configEntries(page: Link, headings: Heading[]): Entry[] {
  const sections: { h: Heading; subs: Heading[] }[] = [];
  for (const h of headings) {
    if (h.depth === 2) {
      sections.push({ h, subs: [] });
    } else if (h.depth === 3) {
      sections.at(-1)?.subs.push(h);
    }
  }
  return sections.map(({ h, subs }) => {
    const self = link(h.text, `${page.href}#${h.slug}`);
    if (subs.length === 0) {
      return self;
    }
    return group(h.text, [
      self,
      ...subs.map((s) => link(under(h.text, s.text), `${page.href}#${s.slug}`)),
    ]);
  });
}

function cliEntries(page: Link, headings: Heading[]): Entry[] {
  const commands = headings.filter((h) => h.depth === 2);
  const out: Entry[] = [];
  const groups = new Map<string, Entry[]>();
  for (const h of commands) {
    const words = h.text.split(WORDS);
    const [, command, sub] = words;
    const href = `${page.href}#${h.slug}`;
    if (!command) {
      out.push(link("walle (global options)", href));
    } else if (sub) {
      groups.get(command)?.push(link(sub, href));
    } else {
      const children = [link(`walle ${command}`, href)];
      groups.set(command, children);
      out.push(group(command, children));
    }
  }
  // A command without subcommands is a plain link, not a group of one.
  return out.map((e) =>
    e.type === "group" && e.entries.length === 1
      ? { ...e.entries[0], label: e.label }
      : e
  ) as Entry[];
}

interface Operation {
  operationId?: string;
  tags?: string[];
}
const METHODS = ["get", "post", "put", "patch", "delete"] as const;

// Operations by tag, in schema order; each link carries its method for the sidebar's chip and
// points at the operation's anchor on the Scalar page.
function apiEntries(page: Link): Entry[] {
  const tags = new Map<string, Entry[]>();
  for (const [path, item] of Object.entries(
    openapi.paths as Record<string, Record<string, Operation>>
  )) {
    for (const method of METHODS) {
      const op = item[method];
      if (!op?.operationId) {
        continue;
      }
      const tag = op.tags?.[0] ?? "default";
      const entry = {
        ...link(
          op.operationId,
          `${page.href}#tag/${tag}/${method.toUpperCase()}${path}`
        ),
        attrs: { "data-method": method },
      } as Entry;
      tags.set(tag, [...(tags.get(tag) ?? []), entry]);
    }
  }
  // In the schema's own tag order (meta, status, dlq, …), not the order paths happen to sort in.
  const order = ((openapi as { tags?: { name: string }[] }).tags ?? []).map(
    (t) => t.name
  );
  const rank = (tag: string) =>
    order.includes(tag) ? order.indexOf(tag) : order.length;
  return [...tags]
    .sort(([a], [b]) => rank(a) - rank(b))
    .map(([tag, entries]) => group(tag, entries));
}

/** The page's link, turned into a folding group: an overview link, then its sections. */
export async function nestedEntry(page: Link, slug: string): Promise<Entry> {
  let sections: Entry[];
  if (slug === "reference/api") {
    sections = apiEntries(page);
  } else {
    const entry = await getEntry("docs", slug);
    if (!entry) {
      return page;
    }
    const { headings } = await render(entry);
    sections =
      slug === "reference/cli"
        ? cliEntries(page, headings)
        : configEntries(page, headings);
  }
  return {
    type: "group",
    label: page.label,
    // The overview link is marked, so the sidebar does not fold it out again.
    entries: [
      {
        ...link("Overview", page.href, page.isCurrent),
        attrs: { "data-overview": "" },
      },
      ...sections,
    ],
    collapsed: !page.isCurrent,
    badge: undefined,
  };
}
