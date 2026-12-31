import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { cn } from "../../lib/utils";

export type ToastKind = "error" | "success" | "info";

interface ToastItem {
  id: number;
  kind: ToastKind;
  message: string;
}

interface ToastContextValue {
  push: (kind: ToastKind, message: string) => void;
}

const ToastContext = createContext<ToastContextValue | null>(null);
const MAX_VISIBLE = 5;
const AUTO_DISMISS_MS = 5000;

export function ToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<ToastItem[]>([]);
  const timers = useRef(new Map<number, ReturnType<typeof setTimeout>>());
  const sequence = useRef(0);

  const dismiss = useCallback((id: number) => {
    const timer = timers.current.get(id);
    if (timer) clearTimeout(timer);
    timers.current.delete(id);
    setItems((current) => current.filter((item) => item.id !== id));
  }, []);

  const push = useCallback((kind: ToastKind, message: string) => {
    const text = message.trim();
    if (!text) return;
    sequence.current += 1;
    const id = sequence.current;
    setItems((current) => [...current.slice(-(MAX_VISIBLE - 1)), { id, kind, message: text.slice(0, 500) }]);
    timers.current.set(id, setTimeout(() => dismiss(id), AUTO_DISMISS_MS));
  }, [dismiss]);

  useEffect(() => {
    const owned = timers.current;
    return () => {
      for (const timer of owned.values()) clearTimeout(timer);
      owned.clear();
    };
  }, []);

  const value = useMemo(() => ({ push }), [push]);
  return <ToastContext.Provider value={value}>
    {children}
    <div aria-live="polite" aria-relevant="additions" className="pointer-events-none fixed right-3 top-3 z-[100] grid w-[min(92vw,26rem)] gap-2">
      {items.map((item) => <ToastCard key={item.id} item={item} onDismiss={() => dismiss(item.id)} />)}
    </div>
  </ToastContext.Provider>;
}

function ToastCard({ item, onDismiss }: { item: ToastItem; onDismiss: () => void }) {
  const variant = item.kind === "error" ? "danger" : item.kind === "success" ? "success" : "info";
  return <div role={item.kind === "error" ? "alert" : "status"}
    className={cn("pointer-events-auto grid grid-cols-[1fr_auto] items-start gap-2 rounded-md border border-input/60 bg-card p-3 text-sm shadow-card",
      variant === "danger" && "border-danger/40", variant === "success" && "border-success/40")}>
    <span className={cn("min-w-0 break-words", variant === "danger" && "text-danger", variant === "success" && "text-success")}>
      {item.kind === "error" ? "Ошибка: " : item.kind === "success" ? "Готово: " : ""}{item.message}
    </span>
    <button type="button" aria-label="Закрыть уведомление" onClick={onDismiss}
      className="rounded-md p-1 text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">✕</button>
  </div>;
}

export function useToast(): ToastContextValue {
  const value = useContext(ToastContext);
  // Pages rendered without the application shell (tests, stories) keep working;
  // notifications are simply not shown there.
  return value ?? NOOP_TOAST;
}

const NOOP_TOAST: ToastContextValue = { push: () => undefined };
