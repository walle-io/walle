import { file, spawnSync } from "bun";

// Checks that every section of the pre-migration README has a home on the site: each `##` and
// `###` heading of README.md at REV must be in MAP, and every page MAP names must exist.
export const REV = "a53b8cd";

// A `###` heading is keyed "<its ## heading> > <heading>", since `###` names repeat
// ("Config", "Errors").
export interface Entry {
  /** Why the heading has no page, or where else its text lives. */
  note?: string;
  /** Site pages (slugs under src/content/docs) that hold the section's text. */
  pages: string[];
}

const SITE_PAGES = new Set(["reference/api"]); // src/pages/reference/api: Scalar, from openapi.json

const QUICKSTART = "getting-started/quickstart";
const INSTALL = "getting-started/installation";
const POSTGRES = "sources/postgres";
const RETENTION = "concepts/retention";
const DOCKER = "deployment/docker";
const API = "operations/api-and-tokens";
const WEB_UI = "operations/web-ui";
const MONITORING = "operations/monitoring";
const ROUTING = "concepts/routing";
const TRANSFORMS = "concepts/transforms";
const KAFKA = "sinks/kafka";
const NATS = "sinks/nats";
const EXACTLY_ONCE = "concepts/exactly-once";

const under = (parent: string, pages: string[], children: string[]) =>
  Object.fromEntries(
    children.map((child) => [`${parent} > ${child}`, { pages }])
  );

export const MAP: Record<string, Entry> = {
  Running: {
    pages: [QUICKSTART, INSTALL, POSTGRES, "operations/migrations"],
  },
  "Running > Stopping and exit codes": {
    pages: [QUICKSTART, "operations/upgrades"],
  },
  "Running > Delivery and failure handling": { pages: ["concepts/delivery"] },
  "Running > Operating the dead-letter queue": {
    pages: ["concepts/dlq", "operations/dlq"],
  },
  "Running > Forgetting a table's schema history": { pages: [POSTGRES] },

  "Log retention and backlog limits": { pages: [RETENTION] },
  ...under(
    "Log retention and backlog limits",
    [RETENTION],
    [
      "What is kept",
      "Backlog limits",
      "Orphaned groups",
      "What the janitor costs",
    ]
  ),
  "Log retention and backlog limits > Settings": {
    pages: [RETENTION, "reference/configuration"],
  },
  "Log retention and backlog limits > Observing it": { pages: [MONITORING] },
  "Log retention and backlog limits > Upgrading to a version with retention": {
    pages: ["operations/upgrades"],
  },

  Deployment: { pages: [INSTALL] },
  "Deployment > What the databases need": { pages: [INSTALL, POSTGRES] },
  "Deployment > Install": { pages: [INSTALL] },
  ...under(
    "Deployment",
    [DOCKER],
    ["Configuration in a container", "Ports and probes", "Stopping"]
  ),
  "Deployment > Upgrades and system-DB migrations": {
    pages: ["operations/migrations"],
  },
  "Deployment > Docker Compose": {
    pages: [QUICKSTART, "deployment/compose"],
  },

  Backfills: { pages: ["operations/backfills"] },

  "Management API": { pages: [API] },
  ...under(
    "Management API",
    [API],
    [
      "Enabling",
      "The `api` section",
      "Authentication",
      "Roles and `data:read`",
      "Endpoints",
      "Pausing a pipeline",
      "Live tail",
      "Audit",
      "Rate limits",
      "Browsers, CORS and TLS",
      "Where the state lives",
    ]
  ),
  "Management API > The OpenAPI document": {
    pages: ["reference/api", API],
  },

  "Web UI": { pages: [WEB_UI] },
  ...under(
    "Web UI",
    [WEB_UI],
    [
      "Screenshots",
      "Enabling and modes",
      "Sessions, cookies and CSRF",
      "Building and running without the UI",
    ]
  ),

  "OIDC sign-in": { pages: ["operations/oidc"] },

  Observability: { pages: [MONITORING] },
  ...under(
    "Observability",
    [MONITORING],
    ["Metrics", "Traces", "Admin listener and Prometheus"]
  ),

  Tuning: { pages: ["operations/tuning"] },

  "Known limitations (spike)": { pages: ["limitations"] },

  "Filtering and routing": { pages: [ROUTING] },
  ...under(
    "Filtering and routing",
    [ROUTING],
    ["Tables and ops", "`filter` and `route` (CEL)", "`route`", "Cost"]
  ),
  // `columns`, transform errors and config changes moved to the transforms page
  ...under(
    "Filtering and routing",
    [TRANSFORMS],
    ["`columns`", "Errors", "Config changes"]
  ),

  "Webhook sink": { pages: ["sinks/webhook"] },

  "Kafka sink": { pages: [KAFKA] },
  ...under(
    "Kafka sink",
    [KAFKA],
    ["Records", "Topics", "Config", "Ordering and failures"]
  ),
  "Kafka sink > Exactly once": { pages: [EXACTLY_ONCE, KAFKA] },

  "NATS sink": { pages: [NATS] },
  ...under(
    "NATS sink",
    [NATS],
    [
      "Config",
      "Subjects and keys",
      "Message",
      "Delivery modes",
      "Streams",
      "Errors",
      "`walle check --connect`",
    ]
  ),
  "NATS sink > Exactly once on NATS": { pages: [EXACTLY_ONCE, NATS] },

  Development: { pages: [], note: "moves to CONTRIBUTING.md" },
  "Third-party code": { pages: ["faq"], note: "also stays in README.md" },
};

const FENCE = /^\s*(?<marker>`{3,}|~{3,})/u;
const HEADING = /^(?<hashes>#{2,3})\s+(?<text>.+?)(?:\s+#+)?\s*$/u;

// Returns the `##` and `###` headings outside fenced code blocks, keyed as in MAP.
export const extractHeadings = (markdown: string): string[] => {
  const keys: string[] = [];
  let fence: string | undefined;
  let parent = "";
  for (const line of markdown.split("\n")) {
    const marker = FENCE.exec(line)?.groups?.marker;
    if (fence !== undefined) {
      if (
        marker?.[0] === fence[0] &&
        marker.length >= fence.length &&
        line.trim() === marker
      ) {
        fence = undefined;
      }
      continue;
    }
    if (marker !== undefined) {
      fence = marker;
      continue;
    }
    const { hashes, text } = HEADING.exec(line)?.groups ?? {};
    if (hashes === undefined || text === undefined) {
      continue;
    }
    if (hashes.length === 2) {
      parent = text;
      keys.push(text);
    } else {
      keys.push(parent ? `${parent} > ${text}` : text);
    }
  }
  return keys;
};

export interface Report {
  /** Mapped page slug to the headings that need it, for pages that do not exist. */
  missingPages: Map<string, string[]>;
  /** MAP keys that are no README heading (a typo, or a renamed section). */
  stale: string[];
  unmapped: string[];
}

export const check = (
  headings: string[],
  map: Record<string, Entry>,
  exists: (slug: string) => boolean
): Report => {
  const unmapped = headings.filter((heading) => !(heading in map));
  const missingPages = new Map<string, string[]>();
  for (const heading of headings) {
    for (const page of map[heading]?.pages ?? []) {
      if (!exists(page)) {
        missingPages.set(page, [...(missingPages.get(page) ?? []), heading]);
      }
    }
  }
  const present = new Set(headings);
  const stale = Object.keys(map).filter((key) => !present.has(key));
  return { unmapped, stale, missingPages };
};

const DOCS = `${import.meta.dir}/../src/content/docs`;

const pageExists = (slug: string) =>
  SITE_PAGES.has(slug) ||
  [`${slug}.md`, `${slug}.mdx`, `${slug}/index.md`, `${slug}/index.mdx`].some(
    (path) => file(`${DOCS}/${path}`).size > 0
  );

if (import.meta.main) {
  const git = spawnSync(["git", "show", `${REV}:README.md`], {
    cwd: import.meta.dir,
  });
  if (!git.success) {
    console.error(
      `readme-coverage: git show ${REV}:README.md failed: ${git.stderr.toString()}`
    );
    process.exit(1);
  }
  const headings = extractHeadings(git.stdout.toString());
  const { unmapped, stale, missingPages } = check(headings, MAP, pageExists);
  for (const heading of unmapped) {
    console.error(`unmapped README heading: ${heading}`);
  }
  for (const key of stale) {
    console.error(`map entry matches no README heading: ${key}`);
  }
  for (const [page, needs] of missingPages) {
    console.error(`missing page ${page} (for: ${needs.join("; ")})`);
  }
  if (unmapped.length + stale.length + missingPages.size > 0) {
    console.error(
      `readme-coverage: ${unmapped.length} unmapped heading(s), ${stale.length} stale map entr(ies), ${missingPages.size} missing page(s)`
    );
    process.exit(1);
  }
  console.log(`readme-coverage: all ${headings.length} README headings mapped`);
}
