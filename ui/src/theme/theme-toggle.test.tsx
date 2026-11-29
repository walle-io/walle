import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { getTheme } from "./theme";
import { ThemeToggle } from "./theme-toggle";

const THEME_SYSTEM = /theme: system/iu;
const THEME_LIGHT = /theme: light/iu;

describe("theme toggle", () => {
  it("cycles system, light, dark and persists", async () => {
    const user = userEvent.setup();
    render(<ThemeToggle />);
    const button = screen.getByRole("button", { name: THEME_SYSTEM });
    expect(getTheme()).toBe("system");

    await user.click(button);
    expect(document.documentElement.dataset.theme).toBe("light");
    expect(localStorage.getItem("walle.theme")).toBe("light");
    expect(button).toHaveAccessibleName(THEME_LIGHT);

    await user.click(button);
    expect(document.documentElement.dataset.theme).toBe("dark");
    expect(localStorage.getItem("walle.theme")).toBe("dark");
    expect(getTheme()).toBe("dark");

    await user.click(button);
    expect(document.documentElement.dataset.theme).toBe("system");
    expect(localStorage.getItem("walle.theme")).toBeNull();
    expect(getTheme()).toBe("system");
  });

  it("survives localStorage throwing", async () => {
    vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new Error("SecurityError");
    });
    vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new Error("QuotaExceededError");
    });
    const user = userEvent.setup();
    render(<ThemeToggle />);
    expect(getTheme()).toBe("system");
    await user.click(screen.getByRole("button", { name: THEME_SYSTEM }));
    expect(document.documentElement.dataset.theme).toBe("light");
    expect(
      screen.getByRole("button", { name: THEME_LIGHT })
    ).toBeInTheDocument();
  });
});
