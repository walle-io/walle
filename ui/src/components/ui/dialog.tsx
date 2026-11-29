import { X } from "lucide-react";
import type { MouseEvent, ReactNode, SyntheticEvent } from "react";
import { useCallback, useEffect, useId, useRef } from "react";
import { cn } from "../../lib/cn";
import { Button } from "./button";

export interface DialogProps {
  children?: ReactNode;
  className?: string;
  description?: ReactNode;
  /** Buttons along the bottom edge. */
  footer?: ReactNode;
  onOpenChange: (open: boolean) => void;
  open: boolean;
  /** `center` is a dialog; `left` and `right` are drawers along that edge. */
  placement?: "center" | "left" | "right";
  title: ReactNode;
}

const PLACEMENT = {
  center:
    "m-auto w-[min(32rem,calc(100vw-2rem))] max-h-[calc(100dvh-2rem)] rounded-lg",
  left: "my-0 mr-auto ml-0 h-dvh max-h-dvh w-[min(20rem,88vw)] rounded-none border-y-0 border-l-0",
  right:
    "my-0 mr-0 ml-auto h-dvh max-h-dvh w-[min(36rem,100vw)] rounded-none border-y-0 border-r-0",
} as const;

/**
 * A modal dialog on the native `<dialog>` element: the browser traps focus, makes the page
 * inert, closes on Escape and puts it in the top layer. Radix Dialog is not used because its
 * scroll lock injects a `<style>` element, which the CSP forbids; the scroll lock here is the
 * `:root:has(dialog:modal)` rule in app.css.
 */
export function Dialog({
  open,
  onOpenChange,
  title,
  description,
  children,
  footer,
  placement = "center",
  className,
}: DialogProps) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();
  const descriptionId = useId();

  useEffect(() => {
    const dialog = ref.current;
    if (!(open && dialog)) {
      return;
    }
    // The element is unmounted rather than closed, so focus is handed back by hand.
    const opener = document.activeElement;
    if (!dialog.open) {
      dialog.showModal();
    }
    return () => {
      if (opener instanceof HTMLElement && opener.isConnected) {
        opener.focus();
      }
    };
  }, [open]);

  const close = useCallback(() => onOpenChange(false), [onOpenChange]);
  const cancel = useCallback(
    (event: SyntheticEvent) => {
      // Escape: let React state close it, so a controlled `open` stays the truth.
      event.preventDefault();
      onOpenChange(false);
    },
    [onOpenChange]
  );
  const pressBackdrop = useCallback(
    (event: MouseEvent) => {
      // A press on the backdrop lands on the dialog element itself.
      if (event.target === event.currentTarget) {
        onOpenChange(false);
      }
    },
    [onOpenChange]
  );

  if (!open) {
    return null;
  }
  return (
    <dialog
      aria-describedby={description ? descriptionId : undefined}
      aria-labelledby={titleId}
      className={cn(
        "border-line bg-surface text-ink shadow-float flex-col border p-0 open:flex",
        "backdrop:bg-scrim",
        PLACEMENT[placement],
        className
      )}
      onCancel={cancel}
      onClose={close}
      onMouseDown={pressBackdrop}
      ref={ref}
    >
      <header className="border-line flex items-start gap-3 border-b px-4 py-3">
        <div className="min-w-0 flex-1">
          <h2 className="text-lg font-semibold" id={titleId}>
            {title}
          </h2>
          {description ? (
            <p className="text-muted mt-0.5 text-sm" id={descriptionId}>
              {description}
            </p>
          ) : null}
        </div>
        <Button aria-label="Close" onClick={close} size="icon" variant="ghost">
          <X aria-hidden="true" className="size-4" />
        </Button>
      </header>
      {children ? (
        <div className="min-h-0 flex-1 overflow-y-auto px-4 py-3">
          {children}
        </div>
      ) : null}
      {footer ? (
        <footer className="border-line flex flex-wrap justify-end gap-2 border-t px-4 py-3">
          {footer}
        </footer>
      ) : null}
    </dialog>
  );
}
