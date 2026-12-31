import { NavLink, Outlet, useLocation } from "react-router";
import { createContext, useContext, useEffect, useState } from "react";
import { Button } from "../components/ui/button";
import { AppFrame } from "../components/ui/app-frame";
import { applyInterfaceSettings } from "../lib/datetime-format";
import { fetchPlatform, type PlatformState } from "../lib/platform-api";

export interface ServiceStatus { platform: "ready"; marketData: "ready" | "not_ready" | "unreachable" }
export interface StatusContext { status: PlatformState<ServiceStatus>; refresh: () => void }
export const marketDataLabel = (value: ServiceStatus["marketData"]): string => ({ ready: "готов", not_ready: "не готов", unreachable: "недоступен" })[value];

const StatusContextValue = createContext<StatusContext | null>(null);
const ApplicationLoadContext = createContext<{ loadedAtUnix: number; interfaceReady: boolean } | null>(null);

export function useApplicationLoad() {
  return useContext(ApplicationLoadContext);
}

/** Service status shared by the layout with mounted pages. */
export function useStatus(): StatusContext {
  const value = useContext(StatusContextValue);
  if (value === null) throw new Error("useStatus requires the AppLayout provider");
  return value;
}

export function AppLayout() {
  const { pathname } = useLocation();
  const [loadedAtUnix] = useState(() => Math.floor(Date.now() / 1000));
  const [interfaceReady, setInterfaceReady] = useState(false);
  const [status, setStatus] = useState<PlatformState<ServiceStatus>>({ kind: "loading" });
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    let cancelled = false;
    void fetchPlatform<ServiceStatus>("/v1/status").then((result) => { if (!cancelled) setStatus(result); });
    return () => { cancelled = true; };
  }, [revision]);
  // Sync persisted interface date/time settings from the platform once per layout mount.
  useEffect(() => {
    let cancelled = false;
    void fetchPlatform<{ value: { interface?: unknown } }>("/v1/settings/ui").then((result) => {
      if (cancelled) return;
      if (result.kind === "ready" && result.data.value.interface !== undefined) applyInterfaceSettings(result.data.value.interface);
      setInterfaceReady(true);
    });
    return () => { cancelled = true; };
  }, []);
  const refresh = () => { setStatus({ kind: "loading" }); setRevision((value) => value + 1); };
  return (
    <AppFrame viewport={pathname === "/chart"} navigation={<>
      <Button asChild variant="navigation" size="sm"><NavLink to="/chart" end>График</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/" end>Обзор</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/setups" end>Сетапы</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/analytics" end>Аналитика</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/runs">Запуски</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/algorithms">Алгоритмы</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/profiles">Профили</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/settings">Настройки</NavLink></Button>
      <Button asChild variant="navigation" size="sm"><NavLink to="/history">История и сбор</NavLink></Button>
    </>} status={<>Сервис данных: {status.kind === "ready" ? marketDataLabel(status.data.marketData) : status.kind === "loading" ? "проверка…" : "статус недоступен"}</>}>
      <StatusContextValue.Provider value={{ status, refresh }}>
        <ApplicationLoadContext.Provider value={{ loadedAtUnix, interfaceReady }}>
          <Outlet />
        </ApplicationLoadContext.Provider>
      </StatusContextValue.Provider>
    </AppFrame>
  );
}
