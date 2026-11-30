import { spawnSync } from "bun";

// Prints the newest `v*` tag for the docs banner (decision D3), or `none`.
const result = spawnSync(
  ["git", "describe", "--tags", "--abbrev=0", "--match", "v*"],
  { stderr: "ignore" }
);
const tag = result.success ? result.stdout.toString().trim() : "";
console.log(tag || "none");
