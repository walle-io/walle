import { useQuery, useQueryClient } from "@tanstack/react-query";
import { ChevronUp, ExternalLink, LogOut, ShieldOff } from "lucide-react";
import { useCallback, useEffect, useId, useRef, useState } from "react";
import type { Principal } from "../../auth/me";
import { authOptionsQuery, safeExternalUrl, signOut } from "../../auth/session";
import { Badge } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";

function when(iso: string): string {
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

/**
 * Who is signed in, with sign-out. A plain disclosure (no popover library, which would inject a
 * `<style>`). `none` mode has no sign-out; `proxy` links to the proxy's own when one is set.
 */
export function UserMenu({ me }: { me: Principal }) {
  const panelId = useId();
  const ref = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [pending, setPending] = useState(false);
  const [failed, setFailed] = useState(false);
  const queryClient = useQueryClient();
  const options = useQuery({
    ...authOptionsQuery,
    enabled: me.kind === "proxy",
  });

  useEffect(() => {
    if (!open) {
      return;
    }
    const close = (e: Event) => {
      if (e instanceof KeyboardEvent && e.key !== "Escape") {
        return;
      }
      if (e instanceof MouseEvent && ref.current?.contains(e.target as Node)) {
        return;
      }
      setOpen(false);
    };
    document.addEventListener("keydown", close);
    document.addEventListener("mousedown", close);
    return () => {
      document.removeEventListener("keydown", close);
      document.removeEventListener("mousedown", close);
    };
  }, [open]);

  const toggle = useCallback(() => setOpen((o) => !o), []);
  const doSignOut = useCallback(async () => {
    setPending(true);
    setFailed(false);
    try {
      await signOut();
      queryClient.clear();
    } catch {
      setFailed(true);
      setPending(false);
    }
  }, [queryClient]);

  if (me.kind === "anonymous") {
    return (
      <p className="text-muted flex min-w-0 items-center gap-2 text-sm">
        <ShieldOff aria-hidden="true" className="size-4 shrink-0" />
        <span className="truncate">local access (no auth)</span>
      </p>
    );
  }

  const canSignOut = me.session !== undefined;
  const proxyLogout =
    me.kind === "proxy"
      ? safeExternalUrl(options.data?.proxy_logout_url)
      : null;

  return (
    <div className="relative min-w-0" ref={ref}>
      <button
        aria-controls={panelId}
        aria-expanded={open}
        className="hover:bg-hover flex w-full min-w-0 items-center gap-2 rounded-md px-1 py-1 text-left"
        onClick={toggle}
        type="button"
      >
        <span className="flex min-w-0 flex-1 flex-col gap-1">
          <span className="truncate text-sm font-medium" title={me.subject}>
            {me.subject}
          </span>
          <span className="flex flex-wrap gap-1">
            {me.role ? (
              <Badge>{me.role}</Badge>
            ) : (
              <Badge tone="failing">no role</Badge>
            )}
          </span>
        </span>
        <ChevronUp aria-hidden="true" className="size-4 shrink-0" />
        <span className="sr-only">Account menu</span>
      </button>
      {open ? (
        <section
          aria-label="Account"
          className="border-line bg-surface absolute bottom-full left-0 z-40 mb-2 flex w-64 max-w-[calc(100vw-2rem)] flex-col gap-3 rounded-lg border p-3 shadow-lg"
          id={panelId}
        >
          <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1 text-sm">
            <dt className="text-faint">Subject</dt>
            <dd className="truncate" title={me.subject}>
              {me.subject}
            </dd>
            <dt className="text-faint">Role</dt>
            <dd>{me.role ?? "no role"}</dd>
            <dt className="text-faint">Kind</dt>
            <dd>{me.kind}</dd>
            {me.permissions.length > 0 ? (
              <>
                <dt className="text-faint">Extra</dt>
                <dd>{me.permissions.join(", ")}</dd>
              </>
            ) : null}
            {me.session ? (
              <>
                <dt className="text-faint">Idle until</dt>
                <dd>{when(me.session.expires_at)}</dd>
                <dt className="text-faint">Ends by</dt>
                <dd>{when(me.session.max_age_at)}</dd>
              </>
            ) : null}
          </dl>
          {canSignOut ? (
            <Button onClick={doSignOut} pending={pending} variant="secondary">
              <LogOut aria-hidden="true" className="size-4" />
              Sign out
            </Button>
          ) : null}
          {failed ? (
            <p className="text-failing text-sm" role="alert">
              Could not sign out. Try again.
            </p>
          ) : null}
          {proxyLogout ? (
            <a
              className="text-accent inline-flex items-center gap-1.5 rounded-sm text-sm underline underline-offset-2"
              href={proxyLogout}
            >
              <ExternalLink aria-hidden="true" className="size-4" />
              Sign out
            </a>
          ) : null}
        </section>
      ) : null}
    </div>
  );
}
