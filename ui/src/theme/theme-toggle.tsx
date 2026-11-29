import { Monitor, Moon, Sun } from "lucide-react";
import { useCallback, useState } from "react";
import { Button } from "../components/ui/button";
import { Tooltip } from "../components/ui/tooltip";
import type { Theme } from "./theme";
import { getTheme, nextTheme, setTheme } from "./theme";

const LABEL: Record<Theme, string> = {
  system: "System",
  light: "Light",
  dark: "Dark",
};
const ICON = { system: Monitor, light: Sun, dark: Moon } as const;

/** Cycles the theme through system, light and dark. */
export function ThemeToggle() {
  const [theme, setState] = useState<Theme>(getTheme);
  const Icon = ICON[theme];
  const next = nextTheme(theme);
  const cycle = useCallback(() => {
    setTheme(next);
    setState(next);
  }, [next]);
  return (
    <Tooltip content={`Switch to ${LABEL[next].toLowerCase()}`}>
      <Button
        aria-label={`Theme: ${LABEL[theme]}. Switch to ${LABEL[next].toLowerCase()}`}
        onClick={cycle}
        size="icon"
        variant="ghost"
      >
        <Icon aria-hidden="true" className="size-4" />
      </Button>
    </Tooltip>
  );
}
