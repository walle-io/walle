import { useSyncExternalStore } from "react";

/** The `md` breakpoint (48rem), where the sidebar replaces the drawer. */
export const MD_UP = "(min-width: 48rem)";

function mediaQuery(query: string): MediaQueryList | undefined {
  return typeof window.matchMedia === "function"
    ? window.matchMedia(query)
    : undefined;
}

/** Whether `query` matches, following changes. */
export function useMediaQuery(query: string): boolean {
  return useSyncExternalStore(
    (onChange) => {
      const list = mediaQuery(query);
      list?.addEventListener("change", onChange);
      return () => list?.removeEventListener("change", onChange);
    },
    () => mediaQuery(query)?.matches ?? true
  );
}
