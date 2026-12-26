import { useQuery } from "@tanstack/react-query";
import { Link, Outlet, useLocation } from "@tanstack/react-router";
import {
  Archive,
  Database,
  History,
  LayoutDashboard,
  Menu,
} from "lucide-react";
import type { ReactNode } from "react";
import { useCallback, useEffect, useId, useState } from "react";
import { useCan, useMe } from "../auth/me";
import { MeProvider } from "../auth/me-provider";
import { pipelineStatus, StatusMark } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Dialog } from "../components/ui/dialog";
import { cn } from "../lib/cn";
import { MD_UP, useMediaQuery } from "../lib/use-media-query";
import { UserMenu } from "../pages/auth/user-menu";
import { ThemeToggle } from "../theme/theme-toggle";
import { pipelinesQuery, sourcesQuery } from "./queries";
import { Wordmark } from "./wordmark";

const ITEM =
  "flex h-8 min-w-0 items-center gap-2 rounded-md px-2 text-muted text-sm transition-colors duration-150 hover:bg-hover hover:text-ink data-[status=active]:bg-surface data-[status=active]:font-medium data-[status=active]:text-ink";
const SUB_ITEM =
  "inline-flex h-6 items-center rounded-sm px-1.5 text-faint text-xs transition-colors duration-150 hover:bg-hover hover:text-ink data-[status=active]:bg-accent-soft data-[status=active]:text-accent";

function Section({ title, children }: { title: string; children: ReactNode }) {
  const id = useId();
  return (
    <div className="mt-5 flex flex-col gap-0.5">
      <h2 className="text-faint px-2 pb-1 text-xs font-medium" id={id}>
        {title}
      </h2>
      <ul aria-labelledby={id} className="flex flex-col gap-0.5">
        {children}
      </ul>
    </div>
  );
}

function Quiet({ children }: { children: ReactNode }) {
  return <li className="text-faint px-2 py-1 text-xs">{children}</li>;
}

function PipelineLinks({ onNavigate }: { onNavigate?: () => void }) {
  const pipelines = useQuery(pipelinesQuery);
  const canTail = useCan("GET /api/v1/pipelines/{pipeline}/tail");
  if (pipelines.isError) {
    return <Quiet>Could not load pipelines</Quiet>;
  }
  if (!pipelines.data) {
    return <Quiet>Loading…</Quiet>;
  }
  if (pipelines.data.length === 0) {
    return <Quiet>None configured</Quiet>;
  }
  return pipelines.data.map((p) => (
    <li key={p.id}>
      <Link
        activeOptions={{ exact: true, includeSearch: true }}
        className={ITEM}
        onClick={onNavigate}
        params={{ pipeline: p.id }}
        search={{}}
        to="/pipelines/$pipeline"
      >
        <StatusMark status={pipelineStatus(p.state)} />
        <span className="truncate">{p.id}</span>
        <span className="sr-only">, {p.state}</span>
      </Link>
      <ul aria-label={`${p.id} views`} className="flex gap-0.5 pb-1 pl-6">
        <li>
          <Link
            activeOptions={{ includeSearch: true }}
            className={SUB_ITEM}
            onClick={onNavigate}
            params={{ pipeline: p.id }}
            search={{ tab: "dlq" }}
            to="/pipelines/$pipeline"
          >
            DLQ
          </Link>
        </li>
        {canTail ? (
          <li>
            <Link
              activeOptions={{ includeSearch: true }}
              className={SUB_ITEM}
              onClick={onNavigate}
              params={{ pipeline: p.id }}
              search={{ tab: "tail" }}
              to="/pipelines/$pipeline"
            >
              Tail
            </Link>
          </li>
        ) : null}
      </ul>
    </li>
  ));
}

function SourceLinks({ onNavigate }: { onNavigate?: () => void }) {
  const sources = useQuery(sourcesQuery);
  if (sources.isError) {
    return <Quiet>Could not load sources</Quiet>;
  }
  if (!sources.data) {
    return <Quiet>Loading…</Quiet>;
  }
  if (sources.data.length === 0) {
    return <Quiet>None configured</Quiet>;
  }
  return sources.data.map((s) => (
    <li key={s.id}>
      <Link
        className={ITEM}
        onClick={onNavigate}
        params={{ source: s.id }}
        to="/sources/$source/schemas"
      >
        <Database aria-hidden="true" className="size-3.5 shrink-0" />
        <span className="truncate">{s.id}</span>
        <span className="sr-only"> schemas</span>
      </Link>
    </li>
  ));
}

/** The navigation: overview, backfills, replays, every pipeline with its state, every source. */
function Rail({ onNavigate }: { onNavigate?: () => void }) {
  const me = useMe().data;
  return (
    <div className="flex h-full min-h-0 flex-col">
      <nav
        aria-label="Main"
        className="min-h-0 flex-1 overflow-y-auto px-3 pb-4"
      >
        <ul className="flex flex-col gap-0.5">
          <li>
            <Link
              activeOptions={{ exact: true }}
              className={ITEM}
              onClick={onNavigate}
              to="/"
            >
              <LayoutDashboard aria-hidden="true" className="size-4 shrink-0" />
              Overview
            </Link>
          </li>
          <li>
            <Link className={ITEM} onClick={onNavigate} to="/backfills">
              <Archive aria-hidden="true" className="size-4 shrink-0" />
              Backfills
            </Link>
          </li>
          <li>
            <Link className={ITEM} onClick={onNavigate} to="/replays">
              <History aria-hidden="true" className="size-4 shrink-0" />
              Replays
            </Link>
          </li>
        </ul>
        <Section title="Pipelines">
          <PipelineLinks onNavigate={onNavigate} />
        </Section>
        <Section title="Sources">
          <SourceLinks onNavigate={onNavigate} />
        </Section>
      </nav>
      <div className="border-line flex items-center gap-2 border-t px-4 py-3">
        <div className="min-w-0 flex-1">{me ? <UserMenu me={me} /> : null}</div>
        <ThemeToggle />
      </div>
    </div>
  );
}

function Shell() {
  const wide = useMediaQuery(MD_UP);
  const [drawer, setDrawer] = useState(false);
  const openDrawer = useCallback(() => setDrawer(true), []);
  const closeDrawer = useCallback(() => setDrawer(false), []);
  const pathname = useLocation({ select: (l) => l.pathname });
  useEffect(() => {
    if (wide) {
      setDrawer(false);
    }
  }, [wide]);
  // Close the drawer after any navigation, including back and forward.
  // biome-ignore lint/correctness/useExhaustiveDependencies: runs on path change by design
  useEffect(() => setDrawer(false), [pathname]);

  return (
    <div
      className={cn(
        "min-h-dvh",
        wide && "grid grid-cols-[15rem_minmax(0,1fr)]"
      )}
    >
      <a
        className="bg-accent text-accent-ink sr-only z-50 rounded-md px-3 py-2 focus:not-sr-only focus:fixed focus:top-2 focus:left-2"
        href="#main"
      >
        Skip to content
      </a>
      {wide ? (
        <aside className="border-line bg-rail sticky top-0 flex h-dvh flex-col border-r">
          <div className="flex h-14 shrink-0 items-center px-5">
            <Link aria-label="walle overview" className="rounded-md" to="/">
              <Wordmark />
            </Link>
          </div>
          <Rail />
        </aside>
      ) : (
        <header className="border-line bg-rail sticky top-0 z-30 flex h-12 items-center gap-2 border-b px-2">
          <Button
            aria-label="Open navigation"
            onClick={openDrawer}
            size="icon"
            variant="ghost"
          >
            <Menu aria-hidden="true" className="size-5" />
          </Button>
          <Link aria-label="walle overview" className="rounded-md" to="/">
            <Wordmark />
          </Link>
        </header>
      )}
      {wide ? null : (
        <Dialog
          className="bg-rail [&>div]:p-0"
          onOpenChange={setDrawer}
          open={drawer}
          placement="left"
          title="Navigation"
        >
          <Rail onNavigate={closeDrawer} />
        </Dialog>
      )}
      <main
        className="min-w-0 px-4 py-5 md:px-6 md:py-6"
        id="main"
        tabIndex={-1}
      >
        <div className="mx-auto w-full max-w-[1400px]">
          <Outlet />
        </div>
      </main>
    </div>
  );
}

/** The signed-in frame: waits for `/me`, then the rail (or the drawer under md) and the page. */
export function Layout() {
  return (
    <MeProvider>
      <Shell />
    </MeProvider>
  );
}
