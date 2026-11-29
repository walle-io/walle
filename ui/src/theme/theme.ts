export type Theme = "system" | "light" | "dark";

const KEY = "walle.theme";

/** The saved theme choice; `system` when none is saved or storage is unavailable. */
export function getTheme(): Theme {
  try {
    const saved = localStorage.getItem(KEY);
    if (saved === "light" || saved === "dark") {
      return saved;
    }
  } catch {
    // Storage blocked (private mode, policy): fall back to what the page shows.
    const shown = document.documentElement.dataset.theme;
    if (shown === "light" || shown === "dark") {
      return shown;
    }
  }
  return "system";
}

/** Applies `theme` to the page and saves it; storage failures only lose persistence. */
export function setTheme(theme: Theme): void {
  document.documentElement.dataset.theme = theme;
  try {
    if (theme === "system") {
      localStorage.removeItem(KEY);
    } else {
      localStorage.setItem(KEY, theme);
    }
  } catch {
    // The choice still applies to this page.
  }
}

/** The next theme in the toggle's cycle: system, light, dark. */
export function nextTheme(theme: Theme): Theme {
  if (theme === "system") {
    return "light";
  }
  return theme === "light" ? "dark" : "system";
}
