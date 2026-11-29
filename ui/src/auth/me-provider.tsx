import type { ReactNode } from "react";
import { useCallback } from "react";
import { ErrorView } from "../app/error-view";
import { Skeleton } from "../components/ui/skeleton";
import { useMe } from "./me";

/**
 * Renders `children` once `/me` has answered. A `401` sends the browser to sign-in (through
 * `ErrorView`); any other failure shows the problem with a retry.
 */
export function MeProvider({ children }: { children: ReactNode }) {
  const me = useMe();
  const { refetch } = me;
  const retry = useCallback(() => {
    refetch();
  }, [refetch]);
  if (me.isPending) {
    return (
      <output
        aria-label="Loading"
        className="flex min-h-dvh flex-col gap-3 p-6"
      >
        <Skeleton className="h-6 w-40" />
        <Skeleton className="h-4 w-72" />
        <Skeleton className="h-32 w-full max-w-3xl" />
      </output>
    );
  }
  if (me.isError) {
    return <ErrorView error={me.error} reset={retry} />;
  }
  return children;
}
