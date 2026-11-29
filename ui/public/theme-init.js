// Runs before first paint (no inline script: the CSP forbids it). Sets
// data-theme to "system", "light" or "dark" from the saved choice.
try {
  const saved = localStorage.getItem("walle.theme");
  document.documentElement.dataset.theme =
    saved === "light" || saved === "dark" ? saved : "system";
} catch {
  document.documentElement.dataset.theme = "system";
}
