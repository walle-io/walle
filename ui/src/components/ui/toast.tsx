import { CircleAlert, CircleCheck, Info, X } from "lucide-react";
import { Toast as ToastPrimitive } from "radix-ui";
import type { ReactNode } from "react";
import { createContext, useCallback, useContext, useState } from "react";
import { cn } from "../../lib/cn";

export type ToastTone = "info" | "success" | "error";

export interface ToastInput {
  description?: ReactNode;
  title: string;
  tone?: ToastTone;
}

type Item = ToastInput & { id: number; open: boolean };

const ToastContext = createContext<((toast: ToastInput) => void) | null>(null);

const ICON = { info: Info, success: CircleCheck, error: CircleAlert } as const;
const ICON_CLASS = {
  info: "text-accent",
  success: "text-healthy",
  error: "text-failing",
} as const;

let nextId = 0;

function ToastItem({
  item,
  onDismiss,
  onRemove,
}: {
  item: Item;
  onDismiss: (id: number) => void;
  onRemove: (id: number) => void;
}) {
  const tone = item.tone ?? "info";
  const Icon = ICON[tone];
  const { id, open } = item;
  const animationEnd = useCallback(() => {
    if (!open) {
      onRemove(id);
    }
  }, [open, id, onRemove]);
  const openChange = useCallback(
    (next: boolean) => {
      if (!next) {
        onDismiss(id);
      }
    },
    [id, onDismiss]
  );
  return (
    <ToastPrimitive.Root
      className={cn(
        "border-line bg-surface text-ink shadow-float flex items-start gap-3 rounded-lg border p-3",
        "data-[state=open]:animate-toast-in data-[state=closed]:animate-toast-out",
        "data-[swipe=move]:translate-x-(--radix-toast-swipe-move-x)"
      )}
      duration={tone === "error" ? 10_000 : 5000}
      onAnimationEnd={animationEnd}
      onOpenChange={openChange}
      open={open}
      type={tone === "error" ? "foreground" : "background"}
    >
      <Icon
        aria-hidden="true"
        className={cn("mt-0.5 size-4 shrink-0", ICON_CLASS[tone])}
      />
      <div className="min-w-0 flex-1">
        <ToastPrimitive.Title className="text-base font-medium">
          {item.title}
        </ToastPrimitive.Title>
        {item.description ? (
          <ToastPrimitive.Description className="text-muted mt-0.5 text-sm">
            {item.description}
          </ToastPrimitive.Description>
        ) : null}
      </div>
      <ToastPrimitive.Close
        aria-label="Dismiss"
        className="text-muted hover:bg-hover hover:text-ink -m-1 rounded-sm p-1"
      >
        <X aria-hidden="true" className="size-4" />
      </ToastPrimitive.Close>
    </ToastPrimitive.Root>
  );
}

/**
 * Hosts the toasts: brief results of an action ("Paused orders", "Retry failed"). Errors stay
 * longer and are announced assertively. Wraps the app once.
 */
export function ToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<Item[]>([]);
  const push = useCallback((toast: ToastInput) => {
    nextId += 1;
    const id = nextId;
    setItems((all) => [...all.slice(-4), { ...toast, id, open: true }]);
  }, []);
  const dismiss = useCallback((id: number) => {
    setItems((all) =>
      all.map((t) => (t.id === id ? { ...t, open: false } : t))
    );
  }, []);
  const remove = useCallback((id: number) => {
    setItems((all) => all.filter((t) => t.id !== id));
  }, []);

  return (
    <ToastContext.Provider value={push}>
      <ToastPrimitive.Provider label="Notification" swipeDirection="right">
        {children}
        {items.map((t) => (
          <ToastItem
            item={t}
            key={t.id}
            onDismiss={dismiss}
            onRemove={remove}
          />
        ))}
        <ToastPrimitive.Viewport className="fixed right-0 bottom-0 z-50 flex w-full max-w-sm flex-col gap-2 p-4 outline-none" />
      </ToastPrimitive.Provider>
    </ToastContext.Provider>
  );
}

/** Shows a toast. Needs `ToastProvider` above. */
export function useToast(): (toast: ToastInput) => void {
  const push = useContext(ToastContext);
  if (!push) {
    throw new Error("useToast needs a ToastProvider");
  }
  return push;
}
