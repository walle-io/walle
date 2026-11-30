import { existsSync } from "node:fs";
import { file, Glob } from "bun";

// Post-build assertion: the built site loads no fonts from the network. Geist is bundled from
// @fontsource-variable; the theme's Astro Fonts API download is switched off in walle-theme.mjs.
export const REMOTE_FONT_HOSTS = [
  "fonts.googleapis",
  "fonts.gstatic",
  "api.fontsource",
  "cdn.jsdelivr",
];

// The directory the Astro Fonts API writes downloaded fonts to.
export const FONTS_API_DIR = "_astro/fonts";

// Returns every remote font host the text mentions.
export const findRemoteFontHosts = (text: string): string[] =>
  REMOTE_FONT_HOSTS.filter((host) => text.includes(host));

if (import.meta.main) {
  const dir = process.argv[2] ?? "dist";
  const files = [
    ...new Glob("**/*.{html,css,js,mjs,json,webmanifest}").scanSync({
      cwd: dir,
    }),
  ];
  const texts = await Promise.all(
    files.map((rel) => file(`${dir}/${rel}`).text())
  );
  let failures = 0;
  for (const [i, rel] of files.entries()) {
    for (const host of findRemoteFontHosts(texts[i] ?? "")) {
      console.error(`${dir}/${rel}: references ${host}`);
      failures += 1;
    }
  }
  if (existsSync(`${dir}/${FONTS_API_DIR}`)) {
    console.error(`${dir}/${FONTS_API_DIR}/ exists: the Astro Fonts API ran`);
    failures += 1;
  }
  if (files.length === 0) {
    console.error(`check-offline-fonts: no files under ${dir}/`);
    process.exit(1);
  }
  if (failures > 0) {
    console.error(`check-offline-fonts: ${failures} network font reference(s)`);
    process.exit(1);
  }
  console.log(
    `check-offline-fonts: ${files.length} file(s), no network font references`
  );
}
