import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  writeFileSync,
} from "node:fs";

// Licenses allowed in the bundle (decision D5).
const ALLOWED = new Set([
  "MIT",
  "ISC",
  "Apache-2.0",
  "BSD-2-Clause",
  "BSD-3-Clause",
  "0BSD",
  "OFL-1.1",
  // Owner decision (D5, revision 3): OSI-approved public-domain dedication; first needed by
  // isbot, which TanStack Router uses only for SSR.
  "Unlicense",
]);
const PARENS = /[()]/gu;
const OR = /\s+OR\s+/u;
const LICENSE_FILE = /^(?:licen[cs]e|copying)(?:\..*)?$/iu;

interface Pkg {
  dependencies?: Record<string, string>;
  license?: string | { type?: string };
  name: string;
  version: string;
}

const checkOnly = process.argv.includes("--check");
const readPkg = (name: string): Pkg =>
  JSON.parse(readFileSync(`node_modules/${name}/package.json`, "utf8"));

const licenseOf = (p: Pkg) =>
  typeof p.license === "string" ? p.license : (p.license?.type ?? "UNKNOWN");

// An SPDX "OR" expression is fine when any alternative is allowed.
const allowed = (expr: string) =>
  expr
    .replace(PARENS, "")
    .split(OR)
    .some((l) => ALLOWED.has(l.trim()));

const root = JSON.parse(readFileSync("package.json", "utf8")) as Pkg;
const seen = new Map<string, Pkg>();
const bad: string[] = [];

const walk = (name: string) => {
  if (seen.has(name)) {
    return;
  }
  if (!existsSync(`node_modules/${name}/package.json`)) {
    bad.push(`${name}: not installed`);
    return;
  }
  const pkg = readPkg(name);
  seen.set(name, pkg);
  if (!allowed(licenseOf(pkg))) {
    bad.push(`${name}@${pkg.version}: ${licenseOf(pkg)}`);
  }
  for (const dep of Object.keys(pkg.dependencies ?? {})) {
    walk(dep);
  }
};
for (const dep of Object.keys(root.dependencies ?? {})) {
  walk(dep);
}

if (bad.length > 0) {
  console.error(`licenses: not allowed:\n  ${bad.join("\n  ")}`);
  process.exit(1);
}
console.log(`licenses: ${seen.size} packages, all allowed`);

if (!checkOnly) {
  const parts = [...seen]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([name, pkg]) => {
      const dir = `node_modules/${name}`;
      const found = readdirSync(dir).find((f) => LICENSE_FILE.test(f));
      const text = found ? readFileSync(`${dir}/${found}`, "utf8") : "";
      return `${name} ${pkg.version}\nLicense: ${licenseOf(pkg)}\n\n${text.trim()}\n`;
    });
  mkdirSync("dist", { recursive: true });
  writeFileSync(
    "dist/THIRD-PARTY-LICENSES.txt",
    parts.join(`\n${"=".repeat(72)}\n\n`)
  );
}
