/** The walle mark: three log segments, offset like a ledger being replayed. */
export function Wordmark() {
  return (
    <span className="inline-flex items-center gap-2">
      <svg
        aria-hidden="true"
        className="text-accent size-5"
        fill="currentColor"
        viewBox="0 0 20 20"
      >
        <rect height="3" rx="1" width="12" x="2" y="3.5" />
        <rect height="3" opacity="0.7" rx="1" width="12" x="4" y="8.5" />
        <rect height="3" opacity="0.45" rx="1" width="12" x="6" y="13.5" />
      </svg>
      <span className="text-lg font-semibold tracking-[-0.02em]">walle</span>
    </span>
  );
}
