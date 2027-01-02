import { useCallback, useEffect, useMemo, useRef, useState, type RefObject } from "react";
import { Link, useLocation, useNavigate } from "react-router";
import { ChevronDown, Flag, List, Pin, Plus, RotateCcw, Search, X, ZoomIn } from "lucide-react";
import { ColorPicker } from "../components/ui/color-picker";
import { DrawingPalette, DrawingStyleBar } from "./chart-drawing-tools";
import { Alert } from "../components/ui/alert";
import { Button } from "../components/ui/button";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle, DialogTrigger } from "../components/ui/dialog";
import { EmptyState } from "../components/ui/empty-state";
import { Field } from "../components/ui/field";
import { Input } from "../components/ui/input";
import { Select } from "../components/ui/select";
import { ChartAdapter, type ChartStatus, type ChartTool } from "../lib/chart-adapter";
import { magnifiedView } from "../lib/chart-navigation";
import { CHART_TIMEFRAMES, bucketAt, describeChartCoverage, shiftBucket, type ChartTimeframe } from "../lib/chart-api";
import type { ChartIndicator } from "../lib/chart-indicators";
import { DEFAULT_RSI_PANEL_RATIO, acceptChartWorkspaceView, getChartWorkspace, useChartWorkspace, type ChartPin, type ChartViewport, type ChartWorkspaceView } from "../lib/chart-workspace";
import { fetchPlatform, type PlatformState } from "../lib/platform-api";
import type { CatalogInstrument } from "./instrument-picker";
import { useRouteActive } from "./route-active";
import { ChartIndicatorsDialog } from "./chart-indicators-dialog";
import { getChartSetupContext, parseChartContextQuery, setupChartNavigation, type ChartDirectContext, type ChartSetupContext, type ChartWorkspaceTargetContext, type SavedSection } from "../lib/chart-setup-context";
import { formatUnix } from "../lib/datetime-format";

function ChartInstrumentPicker({ instruments, selected, onSelect, add = false }: { instruments: CatalogInstrument[]; selected: CatalogInstrument | undefined; onSelect: (instrument: CatalogInstrument) => void; add?: boolean }) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState("");
  const query = search.trim().toLocaleLowerCase();
  const matches = instruments.filter((instrument) => `${instrument.symbol} ${instrument.exchange} ${instrument.category}`.toLocaleLowerCase().includes(query));
  return <Dialog open={open} onOpenChange={(next) => { setOpen(next); if (!next) setSearch(""); }}>
    <DialogTrigger asChild><Button variant="ghost" size="sm" className="max-w-full min-w-0 shrink gap-1.5 px-2 py-0" aria-label={add ? "Добавить инструмент в закреплённые" : `Выбрать инструмент: ${selected?.symbol ?? "не выбран"}, ${selected?.exchange ?? ""}`}>
      {add ? <><Plus className="size-3.5" aria-hidden="true" />Добавить</> : <><span className="min-w-0 truncate font-semibold">{selected?.symbol ?? "Инструмент"}</span><span className="text-xs text-muted-foreground">{selected?.exchange}</span><ChevronDown className="size-3 shrink-0" aria-hidden="true" /></>}
    </Button></DialogTrigger>
    <DialogContent>
      <DialogHeader><DialogTitle>{add ? "Добавить закреплённый инструмент" : "Выбор инструмента"}</DialogTitle><DialogDescription>Инструменты сохранённого каталога, с указанием биржи и категории.</DialogDescription></DialogHeader>
      <Field label="Инструмент или биржа">{(control) => <Input type="search" maxLength={100} value={search} onChange={(event) => setSearch(event.target.value)} {...control} />}</Field>
      <div className="grid max-h-80 gap-1 overflow-y-auto" aria-label="Инструменты">
        {matches.slice(0, 100).map((instrument) => <Button key={instrument.id} variant={instrument.id === selected?.id ? "outline" : "ghost"} className="h-auto justify-between gap-3 py-2 text-left" onClick={() => { onSelect(instrument); setOpen(false); setSearch(""); }}>
          <span className="font-medium">{instrument.symbol}</span><span className="text-xs text-muted-foreground">{instrument.exchange} · {instrument.category}</span>
        </Button>)}
        {matches.length === 0 && <p className="py-6 text-center text-muted-foreground"><Search className="mx-auto mb-2 size-5" aria-hidden="true" />Инструменты не найдены</p>}
      </div>
      {matches.length > 100 && <p className="text-xs text-muted-foreground">Первые 100 из {matches.length}. Уточните поиск.</p>}
    </DialogContent>
  </Dialog>;
}

function ChartWatchlist({ instruments, selectedId, pins, onPins, onSelect }: { instruments: CatalogInstrument[]; selectedId: number | undefined; pins: ChartPin[]; onPins: (pins: ChartPin[]) => void; onSelect: (instrument: CatalogInstrument) => void }) {
  const drag = useRef<{ pointer: number; y: number; moved: boolean } | null>(null);
  const [target, setTarget] = useState<number | null>(null);
  function reorder(index: number, to: number) {
    if (to < 0 || to >= pins.length || index === to) return;
    const next = [...pins];
    next.splice(to, 0, next.splice(index, 1)[0]!);
    onPins(next);
  }
  function dropIndex(button: HTMLElement, x: number, y: number) {
    const row = document.elementFromPoint(x, y)?.closest("li");
    const list = button.closest("ol");
    return row?.parentElement === list ? Array.from(row.parentElement!.children).indexOf(row) : -1;
  }
  return <div className="flex min-h-0 min-w-0 flex-1 flex-col gap-2">
    <div className="flex shrink-0 items-center justify-between gap-1 px-2"><h2 className="text-xs font-medium">Закреплённые</h2><ChartInstrumentPicker instruments={instruments} selected={undefined} add onSelect={(instrument) => { if (!pins.some((pin) => pin.instrumentId === instrument.id)) onPins([...pins, { instrumentId: instrument.id, color: null }]); }} /></div>
    <ol aria-label="Закреплённые инструменты" className="min-h-0 flex-1 gap-0 overflow-y-auto">
      {pins.map((pin, index) => {
        const instrument = instruments.find((item) => item.id === pin.instrumentId);
        const name = instrument?.symbol ?? `#${pin.instrumentId}`;
        const setColor = (color: string | null) => onPins(pins.map(item => item === pin ? { ...item, color } : item));
        return <li key={pin.instrumentId} data-drop={target === index} className={`flex items-center border border-transparent px-0 data-[drop=true]:border-ring data-[drop=true]:bg-accent ${selectedId === pin.instrumentId ? "bg-muted" : ""}`}>
          <ColorPicker defaultValue={pin.color ?? ""} onColorChange={setColor} onClear={pin.color ? () => setColor(null) : undefined}
            trigger={<Button variant="ghost" size="icon" className="size-6 rounded-none" aria-label={`Цвет флажка ${name}`} title={`Цвет флажка ${name}`}>
              <Flag aria-hidden="true" className="size-3.5" fill={pin.color ?? "none"} stroke={pin.color ?? "currentColor"} />
            </Button>} />
          <Button variant="navigation" size="sm" className="h-auto min-w-0 flex-1 cursor-grab touch-none select-none justify-start gap-1.5 rounded-none px-1 py-0.5 active:cursor-grabbing aria-[current=true]:bg-muted aria-[current=true]:text-foreground"
            aria-current={selectedId === pin.instrumentId ? "true" : undefined} aria-label={`Открыть ${name}, ${instrument?.exchange ?? "недоступен"}`}
            title={`${name} · ${instrument?.category ?? "Нет в каталоге"}. Перетащите или нажмите Alt + ↑/↓`} aria-keyshortcuts="Alt+ArrowUp Alt+ArrowDown"
            onKeyDown={event => {
              if (!event.altKey || !["ArrowUp", "ArrowDown"].includes(event.key)) return;
              event.preventDefault(); reorder(index, index + (event.key === "ArrowUp" ? -1 : 1));
            }}
            onPointerDown={event => {
              if (!event.isPrimary || event.button !== 0) return;
              event.currentTarget.setPointerCapture(event.pointerId);
              drag.current = { pointer: event.pointerId, y: event.clientY, moved: false };
            }}
            onPointerMove={event => {
              const start = drag.current;
              if (!event.buttons || !start) return;
              if (start.pointer !== event.pointerId) return;
              if (!start.moved && Math.abs(event.clientY - start.y) < 5) return;
              start.moved = true;
              setTarget(dropIndex(event.currentTarget, event.clientX, event.clientY));
            }}
            onPointerUp={event => {
              if (drag.current?.pointer === event.pointerId && drag.current.moved) reorder(index, dropIndex(event.currentTarget, event.clientX, event.clientY));
              setTarget(null);
            }}
            onPointerCancel={() => { drag.current = null; setTarget(null); }}
            onLostPointerCapture={() => setTarget(null)}
            onClick={event => { if (instrument && (!event.detail || !drag.current?.moved)) onSelect(instrument); drag.current = null; }}>
            <span className="truncate text-xs font-semibold">{name}</span><span className="max-w-[45%] shrink-0 truncate text-[10px] text-muted-foreground">{instrument?.exchange ?? "Нет в каталоге"}</span>
          </Button>
          <Button variant="ghost" size="icon" className="size-6 rounded-none" aria-label={`Убрать закрепление ${name}`} onClick={() => onPins(pins.filter((item) => item.instrumentId !== pin.instrumentId))}><X aria-hidden="true" className="size-3" /></Button>
        </li>;
      })}
    </ol>
    {pins.length === 0 && <p className="px-2 text-xs text-muted-foreground">Добавьте инструмент. Удаление закрепления не удаляет его историю или сохранённый вид.</p>}
  </div>;
}

function CandleChart({ instrument, timeframe, savedView, controlsRef, onViewChange, indicators, indicatorRatio, onIndicatorRatioChange, live = true, exactInitialView = false }: { instrument: Pick<CatalogInstrument, "id" | "symbol" | "exchange">; timeframe: ChartTimeframe; savedView: ChartWorkspaceView | undefined; controlsRef: RefObject<ChartAdapter | null>; onViewChange: (instrumentId: number, timeframe: ChartTimeframe, view: ChartViewport) => void; indicators: ChartIndicator[]; indicatorRatio: number; onIndicatorRatioChange: (ratio: number) => void; live?: boolean; exactInitialView?: boolean }) {
  const active = useRouteActive();
  const host = useRef<HTMLDivElement>(null);
  const tooltip = useRef<HTMLDivElement>(null);
  const [initialView] = useState(() => savedView?.from !== null && savedView?.from !== undefined && savedView.to !== null ? { from: savedView.from, to: savedView.to, priceRange: savedView.priceRange } : undefined);
  const [initialExactView] = useState(exactInitialView);
  const [status, setStatus] = useState<ChartStatus>({ kind: "loading", count: 0 });
  const coverage = describeChartCoverage(status.coverage);
  useEffect(() => {
    if (!host.current || !tooltip.current) return;
    const instance = new ChartAdapter(host.current, tooltip.current, instrument.id, timeframe, setStatus, {
      ...(initialView ? { initialView } : {}),
      onViewChange: (view) => onViewChange(instrument.id, timeframe, view),
      onIndicatorRatioChange,
      live,
      ...(initialExactView ? { exactInitialView: true } : {}),
    });
    controlsRef.current = instance;
    return () => { instance.dispose(); controlsRef.current = null; };
  }, [instrument.id, timeframe, initialView, onViewChange, onIndicatorRatioChange, controlsRef, live, initialExactView]);
  useEffect(() => { controlsRef.current?.setIndicators(indicators); }, [indicators, controlsRef, instrument.id, timeframe]);
  useEffect(() => { controlsRef.current?.setIndicatorRatio(indicatorRatio); }, [indicatorRatio, controlsRef, instrument.id, timeframe]);
  useEffect(() => { controlsRef.current?.setActive(active); }, [active, instrument.id, timeframe, controlsRef]);
  return <div className="flex min-h-0 min-w-0 flex-1 flex-col">
    {status.error && <Alert variant="destructive" role="alert" className="flex shrink-0 flex-wrap items-center justify-between gap-2"><span>{status.error}</span><Button variant="outline" size="sm" onClick={() => controlsRef.current?.retry()}>Повторить чтение</Button></Alert>}
    {status.indicators?.kind === "error" && <Alert variant="warning" role="alert" className="flex shrink-0 flex-wrap items-center justify-between gap-2"><span>{status.indicators.error} Свечи остаются доступны.</span><Button variant="outline" size="sm" onClick={() => controlsRef.current?.retryIndicators()}>Повторить индикаторы</Button></Alert>}
    {indicators.some((item) => item.visible) && <p aria-label="Состояние индикаторов" role="status" className="shrink-0 truncate px-2 py-0.5 text-[10px] text-muted-foreground">{status.indicators?.kind === "loading" ? "Подготовка индикаторов…" : status.indicators?.summaries?.join(" · ") ?? "Индикаторы: ожидание данных"}</p>}
    {coverage && <p aria-label="Покрытие текущего окна" role="status" className="shrink-0 px-2 py-0.5 text-[10px] text-muted-foreground">{coverage}</p>}
    <div className="relative min-h-0 min-w-0 flex-1 overflow-hidden bg-card" aria-busy={status.kind === "loading"}>
      <div ref={tooltip} className="pointer-events-none absolute left-2 right-16 top-1 z-10 truncate text-[10px] tabular-nums text-muted-foreground" aria-label="Свеча под курсором" />
      <div ref={host} role="img" aria-label={`Свечи и объёмы ${instrument.symbol}, ${instrument.exchange}, ${timeframe}`} className="h-full min-h-0 w-full min-w-0 flex-1 cursor-crosshair" />
      {status.history && <p role="status" aria-label="Прогресс истории" className="pointer-events-none absolute right-3 top-7 text-xs text-muted-foreground">Проверено {status.history.loadedBuckets.toLocaleString("ru-RU")} из {status.history.totalBuckets.toLocaleString("ru-RU")} периодов…</p>}
      {status.kind === "loading" && status.count === 0 && <p role="status" className="pointer-events-none absolute left-3 top-7 text-xs text-muted-foreground">Загрузка свечей…</p>}
      {status.kind === "ready" && status.count === 0 && <div className="pointer-events-none absolute inset-0 flex items-center justify-center p-6"><p className="rounded-lg bg-card px-5 py-3 text-center text-muted-foreground">{status.emptyReason ?? "Сохранённых свечей этого таймфрейма нет."}<br />Выберите другой инструмент или период.</p></div>}
    </div>
    <div className="flex shrink-0 flex-wrap items-center justify-end gap-x-3 border-t border-input/40 px-2 py-0.5 text-[10px] text-muted-foreground">
      <span aria-label="Состояние live-потока" role="status" className="mr-auto">{!live ? "Live: отключён для контекста" : status.live?.kind === "live" ? `Live${status.live.incomplete ? " · неполный период" : ""}` : status.live?.kind === "stale" ? "Live: данные устарели" : status.live?.kind === "unavailable" ? "Live: источник недоступен" : status.live?.kind === "connecting" ? "Live: сверка снимка…" : "Live: приостановлен"}</span>
      {(status.live?.kind === "stale" || status.live?.kind === "unavailable") && <button type="button" className="underline" onClick={() => controlsRef.current?.retryLive()}>Повторить live</button>}
      <a href="https://www.tradingview.com/" target="_blank" rel="noreferrer" className="underline underline-offset-2 hover:text-foreground">TradingView Lightweight Charts™</a><a href="/lightweight-charts-NOTICE.txt" target="_blank" rel="noreferrer" className="underline underline-offset-2 hover:text-foreground">Лицензия и NOTICE</a>
    </div>
  </div>;
}

function WorkspaceChartPage({ target }: { target?: ChartWorkspaceTargetContext }) {
  const active = useRouteActive();
  const navigate = useNavigate();
  const workspace = useChartWorkspace();
  const [catalog, setCatalog] = useState<PlatformState<{ instruments: CatalogInstrument[] }>>({ kind: "loading" });
  const [revision, setRevision] = useState(0);
  const [watchlistOpen, setWatchlistOpen] = useState(false);
  const [tool, setTool] = useState<ChartTool>("cursor");
  const [selectedId, setSelectedId] = useState<string | null>(null);
  function chooseTool(next: ChartTool) { setSelectedId(null); setTool(next); }
  const [zoomRevision, setZoomRevision] = useState(0);
  const controlsRef = useRef<ChartAdapter | null>(null);
  const appliedTarget = useRef<string | null>(null);
  const needsCatalog = catalog.kind !== "ready";
  useEffect(() => {
    if (!active || !needsCatalog) return;
    const controller = new AbortController();
    void fetchPlatform<{ instruments: CatalogInstrument[] }>("/v1/instruments", controller.signal).then((result) => {
      if (controller.signal.aborted) return;
      if (result.kind === "ready" && !Array.isArray(result.data.instruments)) setCatalog({ kind: "unreachable", detail: "Некорректный каталог инструментов" });
      else setCatalog(result);
    });
    return () => controller.abort();
  }, [active, needsCatalog, revision]);
  const instruments = catalog.kind === "ready" ? catalog.data.instruments : [];
  const document = workspace.workspace;
  const pins = document?.pins ?? [];
  const targetInstrument = target && catalog.kind === "ready" ? instruments.find((instrument) => instrument.id === target.instrumentId) : undefined;
  const targetMissing = target !== undefined && catalog.kind === "ready" && targetInstrument === undefined;
  const selected = target !== undefined ? targetInstrument : instruments.find((instrument) => instrument.id === document?.selectedInstrumentId)
    ?? pins.map((pin) => instruments.find((instrument) => instrument.id === pin.instrumentId)).find((instrument) => instrument !== undefined) ?? instruments[0];
  const savedView = target !== undefined && selected !== undefined
    ? { timeframe: target.timeframe, from: target.from, to: target.to, priceRange: null }
    : selected ? document?.views[selected.id] : undefined;
  const timeframe = target !== undefined ? target.timeframe : savedView?.timeframe ?? "1m";
  const zoomTimeframe = document?.zoomTimeframe ?? "1m";
  const instrumentId = selected?.id;
  const drawings = instrumentId ? document?.drawingsByInstrument?.[instrumentId] : undefined;
  const selection = drawings?.find((drawing) => drawing.id === selectedId);
  const defaults = document?.drawingDefaults;
  // An accepted single bucket must survive ordinary workspace restoration without navigation padding.
  const exactInitialView = target !== undefined || (savedView?.from !== undefined && savedView.from !== null && bucketAt(savedView.from, timeframe) === savedView.from && savedView.to === shiftBucket(savedView.from, timeframe, 1));
  const pinned = pins.some((pin) => pin.instrumentId === selected?.id);
  const client = workspace.client;
  const saveView = useCallback((instrumentId: number, tf: ChartTimeframe, view: ChartViewport) => client.update({ kind: "view", instrumentId, view: { timeframe: tf, ...view } }), [client]);
  const saveIndicators = useCallback((indicators: ChartIndicator[]) => client.update({ kind: "indicators", indicators }), [client]);
  const saveIndicatorRatio = useCallback((rsiPanelRatio: number) => client.update({ kind: "rsiPanelRatio", rsiPanelRatio }), [client]);
  useEffect(() => {
    if (!active || (tool === "cursor" && !selectedId)) return;
    const cancel = (event: KeyboardEvent) => { if (event.key === "Escape" && !event.defaultPrevented) chooseTool("cursor"); };
    window.addEventListener("keydown", cancel);
    return () => window.removeEventListener("keydown", cancel);
  }, [active, tool, selectedId]);
  useEffect(() => {
    const adapter = controlsRef.current;
    if (!adapter || !instrumentId || workspace.kind !== "ready") return;
    adapter.setTools(active ? tool : "cursor", drawings ?? [], (time, price, viewport) => {
      const view = magnifiedView(viewport, timeframe, zoomTimeframe, time, price, adapter.screenCapacity);
      if (!view) return;
      saveView(instrumentId, zoomTimeframe, view);
      // Initial viewport is consumed only on mount, even when the target TF is unchanged.
      if (timeframe === zoomTimeframe) setZoomRevision((value) => value + 1);
    }, (next) => client.update({ kind: "drawings", instrumentId, drawings: next }), () => setTool("cursor"), defaults ?? {}, selection?.id ?? null, setSelectedId);
  }, [active, client, defaults, drawings, instrumentId, saveView, selection?.id, timeframe, tool, workspace.kind, workspace.generation, zoomRevision, zoomTimeframe]);
  useEffect(() => {
    if (workspace.kind === "ready" && selected && document?.selectedInstrumentId === null) client.update({ kind: "select", instrumentId: selected.id });
  }, [workspace.kind, selected, document?.selectedInstrumentId, client]);
  const targetKey = target ? `${target.instrumentId}:${target.timeframe}:${target.from}:${target.to}` : null;
  useEffect(() => {
    if (!active || target === undefined || targetKey === null || targetInstrument === undefined || workspace.kind !== "ready") return;
    if (appliedTarget.current === targetKey) return;
    appliedTarget.current = targetKey;
    // A setup link enters the ordinary workspace writer, not a detached context page.
    client.update({ kind: "select", instrumentId: targetInstrument.id });
    client.update({ kind: "view", instrumentId: targetInstrument.id, view: { timeframe: target.timeframe, from: target.from, to: target.to, priceRange: null } });
    void navigate("/chart", { replace: true });
  }, [active, client, navigate, target, targetInstrument, targetKey, workspace.kind]);
  const select = (instrument: CatalogInstrument) => { chooseTool("cursor"); client.update({ kind: "select", instrumentId: instrument.id }); setWatchlistOpen(false); };
  const changePins = (next: ChartPin[]) => client.update({ kind: "pins", pins: next });
  const watchlist = <ChartWatchlist instruments={instruments} selectedId={selected?.id} pins={pins} onPins={changePins} onSelect={select} />;
  return <section aria-label="График" className="flex h-full min-h-0 min-w-0 flex-1 flex-col">
    <h1 className="sr-only">График</h1>
    <div className="flex min-w-0 shrink-0 flex-wrap items-center gap-x-1 border-b border-input/60 px-1 py-0">
      {selected && <ChartInstrumentPicker instruments={instruments} selected={selected} onSelect={select} />}
      <Select aria-label="Таймфрейм" className="h-8 w-16 border-0 bg-transparent px-1 py-0 text-xs shadow-none" disabled={workspace.kind !== "ready" || !selected} value={timeframe} onChange={(event) => { setTool("cursor"); if (selected) client.update({ kind: "view", instrumentId: selected.id, view: { from: null, to: null, priceRange: null, timeframe: event.target.value as ChartTimeframe } }); }}>{CHART_TIMEFRAMES.map((value) => <option key={value} value={value}>{value}</option>)}</Select>
      <div className="flex shrink-0 items-center">
        <Button variant="ghost" size="icon" className="size-8 aria-pressed:bg-primary/15 aria-pressed:text-primary" aria-label="Лупа" title="Лупа: выберите точку на графике (Esc для отмены)" aria-pressed={tool === "zoom"} disabled={workspace.kind !== "ready" || !selected} onClick={() => chooseTool(tool === "zoom" ? "cursor" : "zoom")}><ZoomIn aria-hidden="true" className="size-4" /></Button>
        <Select aria-label="Таймфрейм лупы" className="h-8 w-16 border-0 bg-transparent px-1 py-0 text-xs shadow-none" disabled={workspace.kind !== "ready"} value={zoomTimeframe} onChange={(event) => client.update({ kind: "zoomTimeframe", zoomTimeframe: event.target.value as ChartTimeframe })}>{CHART_TIMEFRAMES.map((value) => <option key={value} value={value}>{value}</option>)}</Select>
      </div>
      {document && workspace.kind === "ready" && <ChartIndicatorsDialog key={workspace.generation} indicators={document.indicators} onChange={saveIndicators} timeframe={timeframe} />}
      {selected && <Button variant="ghost" size="icon" className="size-8" title={pinned ? "Убрать закрепление" : "Закрепить инструмент"} aria-label={`${pinned ? "Убрать закрепление" : "Закрепить"} ${selected.symbol}`} aria-pressed={pinned} disabled={workspace.kind !== "ready"} onClick={() => changePins(pinned ? pins.filter((pin) => pin.instrumentId !== selected.id) : [...pins, { instrumentId: selected.id, color: null }])}><Pin aria-hidden="true" className="size-3.5" fill={pinned ? "currentColor" : "none"} /></Button>}
      <Button variant="ghost" size="icon" className="size-8" aria-label="Автошкала цены" title="Автошкала цены" onClick={() => controlsRef.current?.resetPriceScale()}><RotateCcw aria-hidden="true" className="size-3.5" /></Button>
      <Dialog open={watchlistOpen} onOpenChange={setWatchlistOpen}><DialogTrigger asChild><Button variant="ghost" size="icon" className="ml-auto size-8 md:hidden" aria-label="Закреплённые инструменты"><List aria-hidden="true" className="size-4" /></Button></DialogTrigger><DialogContent><DialogHeader><DialogTitle>Закреплённые инструменты</DialogTitle><DialogDescription>Выбор, порядок и цвет флажка сохраняются в рабочем месте.</DialogDescription></DialogHeader>{watchlist}</DialogContent></Dialog>
    </div>
    {workspace.kind === "loading" && <p role="status" className="shrink-0 px-3 py-2 text-xs text-muted-foreground">Загрузка рабочего места…</p>}
    {workspace.error && <Alert variant="destructive" role="alert" className="flex shrink-0 flex-wrap items-center gap-2">{workspace.error}<Button variant="outline" size="sm" onClick={() => { void client.reload(); }}>Повторить загрузку</Button></Alert>}
    {workspace.saveError && <Alert variant="destructive" role="alert" className="flex shrink-0 flex-wrap items-center gap-2">{workspace.saveError}<Button variant="outline" size="sm" onClick={client.retry}>Повторить сохранение</Button></Alert>}
    {workspace.notice && <Alert role="status" className="flex shrink-0 flex-wrap items-center gap-2">{workspace.notice}<Button variant="ghost" size="sm" onClick={client.dismissNotice}>Понятно</Button></Alert>}
    {catalog.kind === "unreachable" && <Alert variant="destructive" role="alert" className="flex shrink-0 flex-wrap items-center gap-2">Каталог недоступен: {catalog.detail}<Button size="sm" variant="outline" onClick={() => setRevision((value) => value + 1)}>Повторить</Button></Alert>}
    {target !== undefined && catalog.kind === "loading" && <p role="status" className="shrink-0 px-3 py-2 text-xs text-muted-foreground">Поиск инструмента сетапа…</p>}
    {targetMissing && <Alert variant="destructive" role="alert">Инструмент сетапа (ID {target?.instrumentId}) отсутствует в каталоге. Другой инструмент не открыт.</Alert>}
    {catalog.kind === "ready" && !selected && <EmptyState title="Нет доступных инструментов" description="В каталоге платформы пока нет инструментов." />}
    <div className="flex min-h-0 min-w-0 flex-1">
      {selected && document && workspace.kind === "ready" && <>
        <DrawingPalette tool={tool} onChoose={chooseTool} />
        <div className="relative flex min-h-0 min-w-0 flex-1">
        {selection && drawings && <DrawingStyleBar drawing={selection} onChange={(style) => {
          client.update({ kind: "drawings", instrumentId: selected.id, drawings: drawings.map((item) => item.id === selection.id ? { ...item, ...style } : item), defaults: { [selection.kind]: style } });
        }} onDelete={() => {
          client.update({ kind: "drawings", instrumentId: selected.id, drawings: drawings.filter((item) => item.id !== selection.id) });
          setSelectedId(null);
        }} />}
        <CandleChart key={`${selected.id}:${timeframe}:${workspace.generation}:${zoomRevision}`} instrument={selected} timeframe={timeframe} savedView={savedView} controlsRef={controlsRef} onViewChange={saveView} indicators={document.indicators} indicatorRatio={document.rsiPanelRatio} onIndicatorRatioChange={saveIndicatorRatio} exactInitialView={exactInitialView} />
        </div>
      </>}
      <aside aria-label="Закреплённые инструменты" className="hidden min-h-0 w-60 shrink-0 flex-col border-l border-input/60 bg-card py-2 md:flex">{watchlist}</aside>
    </div>
  </section>;
}

function SavedContextSection({ label, section }: { label: string; section: SavedSection }) {
  return <details className="min-w-0 text-xs"><summary className="cursor-pointer">{label}: {section.status === "available" ? "сохранено" : "недоступно"}</summary>
    {section.status === "available" ? <pre aria-label={label} className="max-h-32 overflow-auto whitespace-pre-wrap break-words py-1">{JSON.stringify(section.value, null, 2)}</pre> : <p>{section.reason}</p>}
  </details>;
}
/** One replaceable bounded personal layer per contextual mount. The validated context signal
 * gates reactivation too; no document/revision is retained or shared with acceptance/writers. */
function useContextPersonalIndicators(contextSignal: AbortSignal | undefined) {
  const active = useRouteActive(); const [revision, setRevision] = useState(0);
  const [personal, setPersonal] = useState<{ indicators: ChartIndicator[]; rsiPanelRatio: number; hasSnapshot: boolean; loading: boolean; error: string | null }>(() => ({ indicators: [], rsiPanelRatio: DEFAULT_RSI_PANEL_RATIO, hasSnapshot: false, loading: true, error: null }));
  useEffect(() => {
    if (!active || !contextSignal || contextSignal.aborted) return;
    const controller = new AbortController(); const signal = AbortSignal.any([controller.signal, contextSignal]);
    void getChartWorkspace(signal).then(({ indicators, rsiPanelRatio }) => {
      if (!signal.aborted) setPersonal({ indicators, rsiPanelRatio, hasSnapshot: true, loading: false, error: null });
    }).catch((error: unknown) => {
      if (!signal.aborted) setPersonal((current) => ({ ...current, loading: false, error: error instanceof Error ? error.message : "Личные индикаторы недоступны." }));
    });
    return () => controller.abort();
  }, [active, contextSignal, revision]);
  const retry = () => { if (!active || !contextSignal || contextSignal.aborted || personal.loading) return; setPersonal((current) => ({ ...current, loading: true })); setRevision((value) => value + 1); };
  return { ...personal, retry, canRetry: active && !!contextSignal && !contextSignal.aborted };
}
function ContextPersonalIndicatorsNotice({ personal }: { personal: ReturnType<typeof useContextPersonalIndicators> }) {
  return <>{personal.loading && <p role="status" aria-label="Чтение личных индикаторов">Загрузка личных индикаторов… Свечи остаются доступны.</p>}
    {personal.error && <Alert role="alert" aria-label="Личные индикаторы" variant="warning"><span>Личные индикаторы не обновлены: {personal.error} Свечи и контекст остаются доступны. {personal.hasSnapshot ? "Показаны последние успешно прочитанные настройки." : "Пока индикаторы отключены."}</span><Button variant="outline" size="sm" disabled={!personal.canRetry || personal.loading} onClick={personal.retry}>Повторить личные индикаторы</Button></Alert>}</>;
}
function SetupContextChartPage({ setupId }: { setupId: number }) {
  const active = useRouteActive(); const controlsRef = useRef<ChartAdapter | null>(null);
  const [state, setState] = useState<{ kind: "loading" } | { kind: "ready"; context: ChartSetupContext; contextSignal: AbortSignal } | { kind: "error"; error: string }>({ kind: "loading" });
  const [revision, setRevision] = useState(0);
  const context = state.kind === "ready" ? state.context : undefined;
  const navigation = useMemo(() => context ? setupChartNavigation(context) : undefined, [context]);
  const personal = useContextPersonalIndicators(state.kind === "ready" && navigation?.status === "available" ? state.contextSignal : undefined);
  const ignoreView = useCallback(() => { /* Context navigation is local, never a workspace mutation. */ }, []);
  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    void getChartSetupContext(setupId, controller.signal).then((context) => {
      // Identical immutable context keeps the local viewport stable while its authorization signal renews.
      if (!controller.signal.aborted) setState((current) => ({ kind: "ready", context: current.kind === "ready" && JSON.stringify(current.context) === JSON.stringify(context) ? current.context : context, contextSignal: controller.signal }));
    })
      .catch((error: unknown) => { if (!controller.signal.aborted) setState({ kind: "error", error: error instanceof Error ? error.message : "Сохранённый контекст недоступен." }); });
    return () => controller.abort();
  }, [setupId, active, revision]);
  return <section aria-label={`График сохранённого сетапа ${setupId}`} className="flex h-full min-h-0 min-w-0 flex-1 flex-col">
    <div className="grid shrink-0 gap-1 border-b border-input/60 px-3 py-2 text-xs">
      <div className="flex flex-wrap items-center justify-between gap-2"><h1 className="font-semibold">Сохранённый сетап #{setupId}</h1><Link to="/chart" className="text-primary underline">Обычное рабочее место</Link></div>
      <p>Контекст только для просмотра. Рабочее место и сохранённые данные не изменяются. Открытие графика не подтверждает исполнение сделки.</p>
      <p aria-label="Текущий пользовательский слой">Личные индикаторы — текущий пользовательский слой, а не доказанная причина исторического сетапа.</p>
      {context && <>
        <p>{context.instrument.symbol} · {context.instrument.exchange} · {context.instrument.category} · ID {context.instrument.instrumentId} · Сигнал: {formatUnix(context.signalAt)}</p>
        {navigation?.status === "available" && <p aria-label="Момент открытия графика">{navigation.source === "outcome" ? "Вход по сохранённому исходу" : navigation.source === "recommendation" ? "Рекомендуемый вход" : "Время сигнала: вход не сохранён"}: {formatUnix(navigation.at)}</p>}
        <details><summary className="cursor-pointer">Алгоритм: {context.algorithm.id} · версия {context.algorithm.version ?? "не сохранена"}</summary><pre aria-label="Сохранённые параметры алгоритма" className="max-h-32 overflow-auto whitespace-pre-wrap break-words">{JSON.stringify(context.algorithm.params, null, 2)}</pre></details>
        <div className="grid min-w-0 gap-1 sm:grid-cols-3"><SavedContextSection label="Сохранённая рекомендация" section={context.recommendation} /><SavedContextSection label="Сохранённый исход" section={context.outcome} /><SavedContextSection label="Сохранённые причины" section={context.causes} /></div>
        {navigation?.status === "available" && <ContextPersonalIndicatorsNotice personal={personal} />}
      </>}
    </div>
    {state.kind === "loading" && <p role="status" className="p-3">Загрузка сохранённого контекста…</p>}
    {state.kind === "error" && <Alert role="alert" variant="destructive"><span>{state.error}</span><Button variant="outline" size="sm" onClick={() => setRevision((value) => value + 1)}>Повторить контекст</Button></Alert>}
    {navigation?.status === "unavailable" && <Alert role="alert" variant="warning">{navigation.reason}</Alert>}
    {context && navigation?.status === "available" && <CandleChart key={setupId} instrument={{ id: context.instrument.instrumentId, symbol: context.instrument.symbol, exchange: context.instrument.exchange }} timeframe={navigation.view.timeframe}
      savedView={{ ...navigation.view, priceRange: null }} controlsRef={controlsRef} onViewChange={ignoreView} indicators={personal.indicators} indicatorRatio={personal.rsiPanelRatio} onIndicatorRatioChange={ignoreView} live={false} exactInitialView />}
  </section>;
}

type DirectChartInstrument = Pick<CatalogInstrument, "id" | "symbol" | "exchange" | "category">;

/** Validate the whole bounded catalog, retaining only the one requested identity, never a fallback. */
function resolveDirectChartInstrument(data: unknown, instrumentId: number): DirectChartInstrument {
  const invalid = () => new Error("Некорректный каталог инструментов для прямой ссылки. Другой инструмент не открыт.");
  if (!data || typeof data !== "object" || !("instruments" in data) || !Array.isArray(data.instruments) || data.instruments.length > 10_000) throw invalid();
  const text = (value: unknown): value is string => typeof value === "string" && value.trim().length > 0 && value.length <= 4096;
  const ids = new Set<number>(); let selected: DirectChartInstrument | undefined;
  for (const item of data.instruments as unknown[]) {
    if (!item || typeof item !== "object" || Array.isArray(item) || !("id" in item) || typeof item.id !== "number" || !Number.isSafeInteger(item.id) || item.id <= 0 || item.id > 2147483647
      || !("symbol" in item) || !text(item.symbol) || !("exchange" in item) || !text(item.exchange) || !("category" in item) || !text(item.category) || ids.has(item.id)) throw invalid();
    ids.add(item.id);
    if (item.id === instrumentId) selected = { id: item.id, symbol: item.symbol, exchange: item.exchange, category: item.category };
  }
  if (!selected) throw new Error(`Инструмент ID ${instrumentId} отсутствует в доступном каталоге. Другой инструмент не открыт.`);
  return selected;
}

function DirectContextChartPage({ context: { instrumentId, timeframe, from, to } }: { context: ChartDirectContext }) {
  const active = useRouteActive(); const controlsRef = useRef<ChartAdapter | null>(null);
  const [state, setState] = useState<{ kind: "loading" } | { kind: "ready"; instrument: DirectChartInstrument; catalogSignal: AbortSignal } | { kind: "error"; error: string }>({ kind: "loading" });
  const [revision, setRevision] = useState(0);
  const personal = useContextPersonalIndicators(state.kind === "ready" ? state.catalogSignal : undefined);
  const [acceptance, setAcceptance] = useState<{ kind: "idle" | "pending" | "success" } | { kind: "error"; error: string }>({ kind: "idle" });
  const acceptanceRequest = useRef<AbortController | null>(null); const accepted = useRef(false);
  const ignoreView = useCallback(() => { /* Direct navigation and RSI resize stay local; no workspace writer. */ }, []);
  // One explicit request belongs to this exact contextual mount and active route; no background retry.
  useEffect(() => () => {
    const pending = acceptanceRequest.current; acceptanceRequest.current = null;
    if (pending) { pending.abort(); setAcceptance({ kind: "idle" }); }
  }, [active]);
  const acceptView = async () => {
    if (!active || state.kind !== "ready" || state.catalogSignal.aborted || acceptanceRequest.current || accepted.current) return;
    const controller = new AbortController(); acceptanceRequest.current = controller; setAcceptance({ kind: "pending" });
    try {
      await acceptChartWorkspaceView(instrumentId, { timeframe, from, to, priceRange: null }, controller.signal);
      if (controller.signal.aborted || acceptanceRequest.current !== controller) return;
      accepted.current = true; setAcceptance({ kind: "success" });
    } catch (error) {
      if (controller.signal.aborted || acceptanceRequest.current !== controller) return;
      setAcceptance({ kind: "error", error: error instanceof Error ? error.message : "Не удалось принять вид в рабочее место." });
    } finally { if (acceptanceRequest.current === controller) acceptanceRequest.current = null; }
  };
  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    void fetchPlatform<unknown>("/v1/instruments", controller.signal).then((result) => {
      if (controller.signal.aborted) return;
      if (result.kind !== "ready") { setState({ kind: "error", error: `Каталог инструментов недоступен: ${result.kind === "unreachable" ? result.detail : "нет ответа"}. Другой инструмент не открыт.` }); return; }
      try { setState({ kind: "ready", instrument: resolveDirectChartInstrument(result.data, instrumentId), catalogSignal: controller.signal }); }
      catch (error) { setState({ kind: "error", error: error instanceof Error ? error.message : "Некорректный каталог инструментов." }); }
    });
    return () => controller.abort();
  }, [active, instrumentId, revision]);
  return <section aria-label="График по прямой ссылке" className="flex h-full min-h-0 min-w-0 flex-1 flex-col">
    <div className="grid shrink-0 gap-1 border-b border-input/60 px-3 py-2 text-xs">
      <div className="flex flex-wrap items-center justify-between gap-2"><h1 className="font-semibold">График по прямой ссылке</h1><Link to="/chart" className="text-primary underline">Обычное рабочее место</Link></div>
      <p>Личные индикаторы читаются только для отображения. Рабочее место изменяется только при явном принятии вида; live отключён.</p>
      <p aria-label="Окно прямой ссылки">ID {instrumentId} · {timeframe} · UTC seconds [{from}, {to}) · {formatUnix(from)} — {formatUnix(to)}</p>
      {state.kind === "ready" && <><p>{state.instrument.symbol} · {state.instrument.exchange} · {state.instrument.category}</p>
        <ContextPersonalIndicatorsNotice personal={personal} />
        <div><Button variant="outline" size="sm" disabled={!active || state.catalogSignal.aborted || acceptance.kind === "pending" || acceptance.kind === "success"} onClick={() => { void acceptView(); }}>Принять в рабочее место</Button></div>
        {acceptance.kind === "pending" && <p role="status" aria-label="Принятие вида">Чтение актуальной версии и сохранение вида…</p>}
        {acceptance.kind === "success" && <p role="status" aria-label="Принятие вида">Вид принят в рабочее место. Можно открыть обычное рабочее место по ссылке выше.</p>}
        {acceptance.kind === "error" && <Alert role="alert" aria-label="Принятие вида" variant="destructive">{acceptance.error} Для повтора нажмите «Принять в рабочее место»: актуальная версия будет прочитана заново.</Alert>}
      </>}
    </div>
    {state.kind === "loading" && <p role="status" className="p-3">Загрузка инструмента прямой ссылки…</p>}
    {state.kind === "error" && <Alert role="alert" variant="destructive"><span>{state.error}</span><Button variant="outline" size="sm" onClick={() => { setState({ kind: "loading" }); setRevision((value) => value + 1); }}>Повторить каталог</Button></Alert>}
    {state.kind === "ready" && <CandleChart instrument={state.instrument} timeframe={timeframe} savedView={{ timeframe, from, to, priceRange: null }} controlsRef={controlsRef}
      onViewChange={ignoreView} indicators={personal.indicators} indicatorRatio={personal.rsiPanelRatio} onIndicatorRatioChange={ignoreView} live={false} exactInitialView />}
  </section>;
}

/** Freeze the last chart query while another keep-alive route owns the URL. Ordinary chart
 * identity/lifecycle is unchanged; contextual mode owns bounded snapshots, no workspace writer. */
export function ChartPage() {
  const active = useRouteActive(); const location = useLocation(); const [lastSearch, setLastSearch] = useState(location.search);
  if (active && lastSearch !== location.search) setLastSearch(location.search);
  const query = parseChartContextQuery(active ? location.search : lastSearch);
  if (query.kind === "workspace") return <WorkspaceChartPage />;
  if (query.kind === "invalid") return <section aria-label="Ошибка контекста графика"><Alert role="alert" variant="destructive">{query.error} Другой инструмент не открыт.</Alert><Link to="/chart">Обычное рабочее место</Link></section>;
  if (query.kind === "workspace-target") return <WorkspaceChartPage target={query} />;
  if (query.kind === "direct") return <DirectContextChartPage key={`direct:${query.instrumentId}:${query.timeframe}:${query.from}:${query.to}`} context={query} />;
  return <SetupContextChartPage key={query.setupId} setupId={query.setupId} />;
}
