import type { ReactNode } from "react";
import { useMemo } from "react";
import { cn } from "../../lib/cn";

interface Token {
  kind: "key" | "string" | "number" | "literal" | "punct";
  text: string;
}

const TOKEN =
  /(?<str>"(?:\\.|[^"\\])*")(?<colon>\s*:)?|(?<num>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(?<lit>true|false|null)\b|(?<punct>[{}[\],:\s]+)/gu;

/** Splits pretty-printed JSON into coloured tokens; text is rendered as text, never HTML. */
export function tokenize(source: string): Token[] {
  const tokens: Token[] = [];
  for (const m of source.matchAll(TOKEN)) {
    const { str, colon, num, lit } = m.groups ?? {};
    if (str !== undefined) {
      tokens.push({ kind: colon ? "key" : "string", text: str });
      if (colon) {
        tokens.push({ kind: "punct", text: colon });
      }
    } else if (num !== undefined) {
      tokens.push({ kind: "number", text: num });
    } else if (lit === undefined) {
      tokens.push({ kind: "punct", text: m[0] });
    } else {
      tokens.push({ kind: "literal", text: lit });
    }
  }
  return tokens;
}

const CLASS: Record<Token["kind"], string | undefined> = {
  key: "json-key",
  string: "json-string",
  number: "json-number",
  literal: "json-literal",
  punct: undefined,
};

/** A read-only, scrollable, syntax-coloured view of a JSON value (a change, a config). */
export function JsonView({
  value,
  label,
  className,
}: {
  value: unknown;
  /** Names the region for assistive technology, e.g. "Change payload". */
  label: string;
  className?: string;
}) {
  const nodes = useMemo<ReactNode[]>(() => {
    const text =
      value === undefined ? "undefined" : JSON.stringify(value, null, 2);
    return tokenize(text).map((t, i) =>
      CLASS[t.kind] ? (
        // biome-ignore lint/suspicious/noArrayIndexKey: tokens are static for one value
        <span className={CLASS[t.kind]} key={i}>
          {t.text}
        </span>
      ) : (
        t.text
      )
    );
  }, [value]);
  return (
    <section
      aria-label={label}
      className={cn(
        "border-line bg-sunken max-h-96 overflow-auto rounded-md border p-3",
        className
      )}
      // biome-ignore lint/a11y/noNoninteractiveTabindex: a scrollable region must be reachable by keyboard
      tabIndex={0}
    >
      <pre className="text-sm leading-5">
        <code>{nodes}</code>
      </pre>
    </section>
  );
}
