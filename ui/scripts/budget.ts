import { file, Glob, gzipSync } from "bun";

// Bundle budget (decision D7).
const INITIAL_JS_GZIP = 180_000;
const CSS_GZIP = 25_000;
const DIST_RAW = 1_500_000;

interface Entry {
  css?: string[];
  file: string;
  imports?: string[];
  isEntry?: boolean;
}
const manifest = (await file("dist/.vite/manifest.json").json()) as Record<
  string,
  Entry
>;

const gzipSize = async (rel: string) =>
  gzipSync(new Uint8Array(await file(`dist/${rel}`).arrayBuffer())).length;

// Entry chunk plus everything it imports statically.
const js = new Set<string>();
const css = new Set<string>();
const visit = (key: string) => {
  const chunk = manifest[key];
  if (!chunk || js.has(chunk.file)) {
    return;
  }
  js.add(chunk.file);
  for (const c of chunk.css ?? []) {
    css.add(c);
  }
  for (const i of chunk.imports ?? []) {
    visit(i);
  }
};
for (const [key, chunk] of Object.entries(manifest)) {
  if (chunk.isEntry) {
    visit(key);
  }
}

const sum = async (files: Set<string>) =>
  (await Promise.all([...files].map(gzipSize))).reduce((a, b) => a + b, 0);
const jsGzip = await sum(js);
const cssGzip = await sum(css);
let distRaw = 0;
for (const rel of new Glob("**/*").scanSync({ cwd: "dist", dot: true })) {
  if (!rel.endsWith(".br")) {
    distRaw += file(`dist/${rel}`).size;
  }
}

const rows = [
  { name: "initial JS (gzip)", size: jsGzip, limit: INITIAL_JS_GZIP },
  { name: "CSS (gzip)", size: cssGzip, limit: CSS_GZIP },
  { name: "dist (raw)", size: distRaw, limit: DIST_RAW },
];
console.table(
  rows.map((r) => ({
    budget: r.name,
    bytes: r.size,
    limit: r.limit,
    status: r.size > r.limit ? "OVER" : "ok",
  }))
);
if (rows.some((r) => r.size > r.limit)) {
  console.error("budget: over the limit");
  process.exit(1);
}
