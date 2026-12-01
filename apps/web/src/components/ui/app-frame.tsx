import { createContext, useContext, useLayoutEffect, useRef, type ReactNode } from "react";
import { ThemeSelect } from "./theme-select";

export function AppSurface({ children }: { children: ReactNode }) {
  return <div data-slot="app-surface" className="relative isolate min-h-dvh bg-background font-sans text-sm text-foreground antialiased">
    {children}
  </div>;
}

const SessionSlotContext = createContext<ReactNode>(null);

export function SessionSlotProvider({ value, children }: { value: ReactNode; children: ReactNode }) {
  return <SessionSlotContext.Provider value={value}>{children}</SessionSlotContext.Provider>;
}

export function SessionSlot() {
  return <>{useContext(SessionSlotContext)}</>;
}

export function AppFrame({ navigation, status, children, viewport = false }: { navigation: ReactNode; status: ReactNode; children: ReactNode; viewport?: boolean }) {
  const frame = useRef<HTMLDivElement>(null);
  const header = useRef<HTMLElement>(null);
  useLayoutEffect(() => {
    const update = () => {
      const height = header.current?.getBoundingClientRect().height;
      if (height) frame.current?.style.setProperty("--app-header-height", `${height}px`);
    };
    update();
    if (typeof ResizeObserver === "undefined" || !header.current) return;
    const observer = new ResizeObserver(update);
    observer.observe(header.current);
    return () => observer.disconnect();
  }, []);
  return <div ref={frame} data-slot="app-frame" className={viewport ? "flex h-dvh flex-col overflow-hidden" : "flex flex-col"}>
    <header ref={header} className="sticky top-0 z-20 shrink-0 border-b border-input/60 bg-background">
      <div className="flex w-full flex-wrap items-center justify-between gap-x-3 gap-y-1 px-2 py-1 sm:px-4">
        <div data-slot="app-header-navigation" className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-1">
          <span className="flex shrink-0 items-center gap-2.5 font-semibold tracking-tight">
            <span aria-hidden="true" className="size-3.5 rounded-full border-2 border-primary" />
            Trade Setups
          </span>
          <nav className="flex min-w-0 flex-wrap items-center gap-1" aria-label="Основная навигация">{navigation}</nav>
        </div>
        <div data-slot="app-header-actions" className="ml-auto flex min-w-0 flex-wrap items-center justify-end gap-x-3 gap-y-1">
          <span className="rounded-full border border-input/60 bg-muted/40 px-3 py-1.5 text-xs text-muted-foreground">{status}</span>
          <ThemeSelect />
          <SessionSlot />
        </div>
      </div>
    </header>
    <main data-slot="app-main" className={viewport ? "min-h-0 min-w-0 w-full flex-1 overflow-hidden" : "mx-auto min-w-0 w-full max-w-7xl flex-1 px-4 py-6 sm:px-6 sm:py-8"}>
      <div data-slot="page-card" className={viewport ? "h-full min-h-0 min-w-0" : "min-w-0"}>{children}</div>
    </main>
  </div>;
}

export function AuthFrame({ children }: { children: ReactNode }) {
  return <main className="flex min-h-dvh flex-col items-center justify-center gap-4 p-6">
    <div className="flex w-full max-w-sm justify-end"><ThemeSelect /></div>
    {children}
  </main>;
}
