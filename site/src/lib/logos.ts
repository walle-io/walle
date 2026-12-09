// The marks of the integrations walle names: brand marks from simple-icons (CC0 paths; the marks
// stay their owners' trademarks and only name the integration) and plain stroke glyphs where
// simple-icons has none. Used by Logo.astro and by the sidebar icons Head.astro draws.
import {
  siApachekafka,
  siApple,
  siDocker,
  siHelm,
  siKubernetes,
  siLinux,
  siNatsdotio,
  siOpentelemetry,
  siPostgresql,
  siPrometheus,
  siPython,
  siRedis,
  siRust,
  siTerraform,
  siYaml,
} from "simple-icons";

export const brands = {
  apple: siApple,
  docker: siDocker,
  helm: siHelm,
  kafka: siApachekafka,
  kubernetes: siKubernetes,
  linux: siLinux,
  nats: siNatsdotio,
  opentelemetry: siOpentelemetry,
  postgresql: siPostgresql,
  prometheus: siPrometheus,
  python: siPython,
  redis: siRedis,
  rust: siRust,
  terraform: siTerraform,
  yaml: siYaml,
};

// 24×24 stroke glyphs, drawn to sit beside the filled brand marks.
export const glyphs = {
  stdout: '<path d="M4 7l5 5-5 5"/><path d="M12 17h8"/>',
  webhook:
    '<path d="M3 12h12"/><path d="M11 7.5 15.5 12 11 16.5"/><path d="M19.5 4v16"/>',
  sqs: '<rect x="3" y="5" width="18" height="4" rx="1"/><rect x="3" y="10" width="18" height="4" rx="1"/><rect x="3" y="15" width="18" height="4" rx="1"/>',
  enrich:
    '<ellipse cx="9" cy="6" rx="6" ry="2.5"/><path d="M3 6v6c0 1.4 2.7 2.5 6 2.5"/><path d="M15 6v3"/><path d="M14 17h7M17.5 13.5v7"/>',
  sns: '<circle cx="5" cy="12" r="2.5"/><circle cx="19" cy="5" r="2"/><circle cx="19" cy="12" r="2"/><circle cx="19" cy="19" r="2"/><path d="M7.5 12H17M7 10.5l10-5M7 13.5l10 5"/>',
};

export type LogoName = keyof typeof brands | keyof typeof glyphs;

/** The mark as a standalone 24×24 SVG document, for a CSS mask. */
export function logoSvg(name: LogoName): string {
  if (name in brands) {
    const { path } = brands[name as keyof typeof brands];
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24"><path d="${path}"/></svg>`;
  }
  const glyph = glyphs[name as keyof typeof glyphs];
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="#000" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">${glyph}</svg>`;
}
