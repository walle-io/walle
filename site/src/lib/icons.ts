// Icons of the docs navigation: a Lucide icon (ISC) per sidebar group and per page, and the
// integration's own mark (src/lib/logos.ts) for source, sink and deployment pages. Pages without an
// entry get none. Keys are page slugs (no base, no slashes at the ends) and sidebar group labels.
import {
  Activity,
  Archive,
  BookOpen,
  Braces,
  CheckCheck,
  CircleArrowUp,
  CircleHelp,
  Database,
  DatabaseZap,
  Download,
  DraftingCompass,
  Expand,
  Filter,
  FolderOpen,
  GitMerge,
  History,
  Inbox,
  KeyRound,
  Layers,
  LayoutDashboard,
  Lightbulb,
  List,
  RefreshCw,
  Rocket,
  ScrollText,
  Send,
  Server,
  Settings,
  Shield,
  ShieldCheck,
  Shuffle,
  SlidersHorizontal,
  SquareTerminal,
  TriangleAlert,
  Zap,
} from "lucide-static";
import type { LogoName } from "./logos";
import { brands, glyphs } from "./logos";

const groups: Record<string, string> = {
  "Getting started": Rocket,
  Concepts: Lightbulb,
  Sources: Database,
  Sinks: Send,
  Deployment: Server,
  Operations: Activity,
  Project: FolderOpen,
  Reference: BookOpen,
  Changelog: History,
  // the folding reference pages
  Configuration: Settings,
  CLI: SquareTerminal,
};

const pages: Record<string, string> = {
  "getting-started/quickstart": Zap,
  "getting-started/installation": Download,
  "concepts/architecture": Layers,
  "concepts/internal-log": ScrollText,
  "concepts/delivery": Send,
  "concepts/routing": Filter,
  "concepts/transforms": Shuffle,
  "concepts/enrichment": GitMerge,
  "concepts/dlq": Inbox,
  "concepts/retention": Archive,
  "concepts/exactly-once": CheckCheck,
  "concepts/scaling": Expand,
  "operations/monitoring": Activity,
  "operations/api-and-tokens": KeyRound,
  "operations/web-ui": LayoutDashboard,
  "operations/oidc": ShieldCheck,
  "operations/dlq": Inbox,
  "operations/backfills": RefreshCw,
  "operations/replay": History,
  "operations/tuning": SlidersHorizontal,
  "operations/upgrades": CircleArrowUp,
  "operations/migrations": DatabaseZap,
  limitations: TriangleAlert,
  security: Shield,
  faq: CircleHelp,
  design: DraftingCompass,
  "reference/configuration": Settings,
  "reference/cli": SquareTerminal,
  "reference/api": Braces,
  changelog: List,
};

/** Integration pages, drawn with the integration's mark. */
export const marks: Record<string, LogoName> = {
  "sources/postgres": "postgresql",
  "sinks/stdout": "stdout",
  "sinks/webhook": "webhook",
  "sinks/kafka": "kafka",
  "sinks/nats": "nats",
  "sinks/sqs": "sqs",
  "sinks/sns": "sns",
  "sinks/redis": "redis",
  "deployment/docker": "docker",
  "deployment/compose": "docker",
  "deployment/kubernetes": "kubernetes",
  "deployment/helm": "helm",
  "deployment/helm-values": "helm",
};

/** A mark as inline SVG in currentColor. */
export function markSvg(name: LogoName): string {
  if (name in brands) {
    const { path } = brands[name as keyof typeof brands];
    return `<svg aria-hidden="true" viewBox="0 0 24 24" fill="currentColor"><path d="${path}"/></svg>`;
  }
  const glyph = glyphs[name as keyof typeof glyphs];
  return `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${glyph}</svg>`;
}

// Lucide ships a full SVG document; drop its size and class so CSS sizes it, and hide it from AT.
const SIZE_ATTRS = /\s(?:width|height|class)="[^"]*"/gu;
const SVG_OPEN = /^<svg[^>]*>/u;
const clean = (svg: string) =>
  svg
    .trim()
    .replace(SVG_OPEN, (open) =>
      open.replace(SIZE_ATTRS, "").replace("<svg", '<svg aria-hidden="true"')
    );

export function groupIcon(label: string): string | undefined {
  const icon = groups[label];
  return icon ? clean(icon) : undefined;
}

/** The icon of a page, from its slug. */
export function pageIcon(slug: string): string | undefined {
  const mark = marks[slug];
  if (mark) {
    return markSvg(mark);
  }
  const icon = pages[slug];
  return icon ? clean(icon) : undefined;
}
