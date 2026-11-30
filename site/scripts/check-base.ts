import { file, Glob } from "bun";

// Post-build assertion: every root-relative link in the built HTML carries the Pages base path,
// so the site works under https://walle-io.github.io/walle/.
export const BASE = "/walle/";

const ATTR =
  /\b(?<name>href|src|srcset)\s*=\s*(?:"(?<dq>[^"]*)"|'(?<sq>[^']*)'|(?<bare>[^\s"'>]+))/giu;
const IGNORED = /^(?:#|mailto:|data:|https?:\/\/|\/\/)/iu;
const WHITESPACE = /\s+/u;

const urls = (name: string, value: string) =>
  name.toLowerCase() === "srcset"
    ? value
        .split(",")
        .map((candidate) => candidate.trim().split(WHITESPACE)[0] ?? "")
        .filter(Boolean)
    : [value.trim()];

// Returns every href/src/srcset URL that is root-relative but outside the base path.
export const findBadRefs = (html: string): string[] => {
  const bad: string[] = [];
  for (const match of html.matchAll(ATTR)) {
    const { name = "", dq, sq, bare } = match.groups ?? {};
    for (const url of urls(name, dq ?? sq ?? bare ?? "")) {
      if (!IGNORED.test(url) && url.startsWith("/") && !url.startsWith(BASE)) {
        bad.push(`${name}="${url}"`);
      }
    }
  }
  return bad;
};

if (import.meta.main) {
  const dir = process.argv[2] ?? "dist";
  const pages = [...new Glob("**/*.html").scanSync({ cwd: dir })];
  const texts = await Promise.all(
    pages.map((rel) => file(`${dir}/${rel}`).text())
  );
  let failures = 0;
  for (const [i, rel] of pages.entries()) {
    const bad = findBadRefs(texts[i] ?? "");
    for (const ref of bad) {
      console.error(`${dir}/${rel}: ${ref} is missing the ${BASE} base`);
    }
    failures += bad.length;
  }
  if (pages.length === 0) {
    console.error(`check-base: no HTML files under ${dir}/`);
    process.exit(1);
  }
  if (failures > 0) {
    console.error(`check-base: ${failures} link(s) outside ${BASE}`);
    process.exit(1);
  }
  console.log(
    `check-base: ${pages.length} page(s), every root-relative link is under ${BASE}`
  );
}
