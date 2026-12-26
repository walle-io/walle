import type { ChangeEvent, FormEvent, ReactNode } from "react";
import { useCallback, useEffect, useId, useState } from "react";
import { Button } from "./button";
import { Dialog } from "./dialog";

export interface ConfirmDialogProps {
  children?: ReactNode;
  /** The confirm button's label: the action, e.g. "Discard all". */
  confirmLabel: string;
  /** When set, the operator must type exactly this text before confirming. */
  confirmText?: string;
  description?: ReactNode;
  /**
   * The other button's label. "Cancel" unless the action itself cancels something, where that
   * would say the opposite of what it does.
   */
  dismissLabel?: string;
  /** Why the action failed; shown inside the dialog, since a modal hides the toast viewer. */
  error?: ReactNode;
  onConfirm: () => void;
  onOpenChange: (open: boolean) => void;
  open: boolean;
  /** Shows the confirm button as busy while the action runs. */
  pending?: boolean;
  title: ReactNode;
  tone?: "default" | "danger";
}

/** Asks before a consequential action; destructive ones can require typing a name. */
export function ConfirmDialog({
  open,
  onOpenChange,
  title,
  description,
  error,
  confirmLabel,
  confirmText,
  dismissLabel = "Cancel",
  tone = "default",
  pending = false,
  onConfirm,
  children,
}: ConfirmDialogProps) {
  const [typed, setTyped] = useState("");
  const inputId = useId();
  useEffect(() => {
    if (!open) {
      setTyped("");
    }
  }, [open]);
  const ready = confirmText === undefined || typed === confirmText;

  const confirm = useCallback(() => {
    if (ready && !pending) {
      onConfirm();
    }
  }, [ready, pending, onConfirm]);
  const submit = useCallback(
    (event: FormEvent) => {
      event.preventDefault();
      confirm();
    },
    [confirm]
  );
  const cancel = useCallback(() => onOpenChange(false), [onOpenChange]);
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => setTyped(event.target.value),
    []
  );
  const body =
    children !== undefined || confirmText !== undefined || Boolean(error);

  return (
    <Dialog
      description={description}
      footer={
        <>
          <Button onClick={cancel}>{dismissLabel}</Button>
          <Button
            disabled={!ready}
            onClick={confirm}
            pending={pending}
            variant={tone === "danger" ? "danger" : "primary"}
          >
            {confirmLabel}
          </Button>
        </>
      }
      onOpenChange={onOpenChange}
      open={open}
      title={title}
    >
      {body ? (
        <form className="flex flex-col gap-3" onSubmit={submit}>
          {children}
          {error ? (
            <p className="text-failing text-sm" role="alert">
              {error}
            </p>
          ) : null}
          {confirmText === undefined ? null : (
            <div className="flex flex-col gap-1.5">
              <label className="text-sm" htmlFor={inputId}>
                Type{" "}
                <code className="bg-sunken text-ink rounded-sm px-1 py-0.5">
                  {confirmText}
                </code>{" "}
                to confirm
              </label>
              <input
                autoCapitalize="off"
                autoComplete="off"
                className="border-line-strong bg-surface placeholder:text-faint h-8 rounded-md border px-2 font-mono text-base"
                id={inputId}
                onChange={type}
                spellCheck={false}
                value={typed}
              />
            </div>
          )}
        </form>
      ) : null}
    </Dialog>
  );
}
