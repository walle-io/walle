import { Link } from "@tanstack/react-router";

/** The words of a missing page, without a landmark, for pages that already sit in `<main>`. */
export function NotFoundBody({ className }: { className?: string }) {
  return (
    <div className={className}>
      <p className="num text-faint text-sm">404</p>
      <h1 className="text-2xl font-semibold">No page at this address</h1>
      <p className="text-muted">
        The link may be stale, or the pipeline or source it named was renamed.
      </p>
      <p>
        <Link className="text-accent underline" to="/">
          Go to the overview
        </Link>
      </p>
    </div>
  );
}

/** An unknown address. */
export function NotFound() {
  return (
    <main className="mx-auto flex min-h-dvh max-w-xl flex-col justify-center gap-2 px-4">
      <NotFoundBody className="flex flex-col gap-2" />
    </main>
  );
}
