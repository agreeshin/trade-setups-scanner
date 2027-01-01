import {
  CandlestickSeries, ColorType, CrosshairMode, HistogramSeries, LineStyle, TickMarkType, createChartEx,
  type IChartApi, type ISeriesApi, type Logical, type LogicalRange, type Time, type UTCTimestamp,
} from "lightweight-charts";
import { ChartCalendarAxis } from "./chart-calendar-axis";
import {
  CHART_PAGE_BUCKETS, MAX_CACHED_BUCKETS, bucketAt, bucketDistance, getChartBars,
  mergeChartRanges, missingChartRanges, shiftBucket, describeChartBarQuality, type ChartBar, type ChartBarsPage, type ChartCoverage, type ChartRange, type ChartTimeframe,
} from "./chart-api";
import { effectiveTimezone, formatUnix, subscribeInterfaceSettings } from "./datetime-format";
import { randomRequestId } from "./utils";
import { centeredPriceRange, chartRequestRange, logicalToView, screenBuckets, timeAtLogical, viewToLogical, zoomLogicalRange, type ChartPriceRange, type ChartView } from "./chart-navigation";
import { ChartIndicatorRenderer } from "./chart-indicator-renderer";
import { indicatorDue, mergeIndicatorPage } from "./chart-indicator-layers";
import { MAX_CHART_INDICATORS, MAX_INDICATOR_ITEMS, computationKey, indicatorName, qualityLabel, requestChartIndicators, type ChartIndicator, type IndicatorComputation, type IndicatorResponse, type IndicatorResult, type IndicatorScope, type IndicatorStatus } from "./chart-indicators";
import { ChartLiveClient, MAX_LIVE_CANDLES, type ChartLiveCandle, type ChartLiveStatus, type ChartLiveTransport } from "./chart-live";
import { ChartSavedPositionPrimitive, type ChartSavedPosition } from "./chart-saved-position";
import { ChartSavedCausesPrimitive, type ChartSavedCause } from "./chart-saved-causes";
import { ChartDrawingsPrimitive } from "./chart-drawings";
import { defaultDrawingStyle, type ChartDrawing, type ChartDrawingDefaults, type ChartDrawingKind, type ChartViewport } from "./chart-workspace";

export type { ChartView } from "./chart-navigation";
function historyChanged(error: unknown): boolean {
  return error instanceof Error && (error.message === "chart_source_changed" || error.message.endsWith("HTTP 409 · chart_source_changed."));
}
/** The server shares its request permits with candles; a busy pool is transient, not a layer error. */
function indicatorBusy(error: unknown): boolean {
  return error instanceof Error && error.message.includes("HTTP 429");
}

function historyBackoff(attempt: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => { clearTimeout(timer); signal.removeEventListener("abort", done); resolve(); };
    const timer = setTimeout(done, 300 * 2 ** attempt);
    signal.addEventListener("abort", done, { once: true });
  });
}

export type ChartTool = "cursor" | "zoom" | "erase" | ChartDrawing["kind"];
export interface ChartAdapterOptions {
  initialView?: ChartView;
  /** Already-validated direct context: preserve even a single bucket instead of navigation padding. */
  exactInitialView?: boolean;
  onViewChange?: (view: ChartView) => void;
  indicatorRatio?: number;
  onIndicatorRatioChange?: (ratio: number) => void;
  live?: boolean | ChartLiveTransport;
  savedPosition?: ChartSavedPosition;
  savedCauses?: readonly ChartSavedCause[];
}

export interface ChartStatus {
  kind: "loading" | "ready" | "error";
  count: number;
  error?: string | undefined;
  emptyReason?: string | undefined;
  coverage?: ChartCoverage;
  history?: { loadedBuckets: number; totalBuckets: number };
  indicators?: IndicatorStatus;
  live?: ChartLiveStatus;
}

/** Resolve light-dark() design tokens through CSS, not a second hard-coded chart palette. */
function chartColors(host: HTMLElement) {
  const probe = document.createElement("span");
  probe.hidden = true; host.append(probe);
  const color = (className: string) => { probe.className = className; return getComputedStyle(probe).color; };
  const colors = { background: color("text-card"), text: color("text-muted-foreground"), grid: color("text-input"), up: color("text-success"), down: color("text-danger"), cause: color("text-primary") };
  probe.remove();
  return colors;
}
function unixTime(time: Time): number {
  if (typeof time === "number") return time;
  if (typeof time === "string") return Date.parse(time) / 1000;
  return Date.UTC(time.year, time.month - 1, time.day) / 1000;
}

/** One mounted chart owns bounded candles, coverage, listeners and requests. Dispose releases all.
 * At most 10,000 buckets and six 64-character decimal fields/bar (< 6 MiB raw strings plus engine
 * arrays) are retained. Coverage is clipped to that same domain, so evicted windows can reload. */
export class ChartAdapter {
  private readonly chart: IChartApi;
  private readonly calendarAxis: ChartCalendarAxis;
  private readonly candles: ISeriesApi<"Candlestick">;
  private readonly volumes: ISeriesApi<"Histogram">;
  private bars = new Map<number, ChartBar>();
  private covered: ChartRange[] = [];
  private domain: ChartRange | undefined;
  private target: ChartRange | undefined;
  private active = false;
  private disposed = false;
  private initialized = false;
  private busy = false;
  /** Only a candle page is a visible loading state; horizon confirmations and indicator
   * increments run under `busy` without toggling the chart's aria-busy every live close. */
  private loadingCandles = false;
  private dragging = false;
  private priceGesture = false;
  private applying = false;
  private failure: string | undefined;
  private emptyReason: string | undefined;
  private coverages: { range: ChartRange; coverage: ChartCoverage }[] = [];
  private controller: AbortController | undefined;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private wheelPending = false;
  private view: ChartRange | undefined;
  private exactRangeLocked = false;
  private exactMaxSpacing = 0;
  private manualPrice: ChartPriceRange | null = null;
  private gestureView: ChartRange | undefined;
  private priceStart: { y: number; height: number; range: ChartPriceRange; previous: ChartPriceRange | null } | undefined;
  private pointerId: number | undefined;
  private lastNotified: ChartView | undefined;
  private loadAgain = false;
  private themeDirty = false;
  private timezoneDirty = false;
  private readonly cleanup: (() => void)[] = [];
  private indicators: readonly ChartIndicator[] = [];
  private indicatorResponse: IndicatorResponse | undefined;
  private indicatorCoverage = new Map<string, ChartRange[]>();
  /** Ranges merged at the current knowledge horizon; the increment is requested once per asOf. */
  private indicatorFresh = new Map<string, ChartRange[]>();
  private indicatorFreshHorizons = new Map<string, number>();
  private indicatorHorizons = new Map<string, number>();
  private indicatorStatus: IndicatorStatus = { kind: "idle" };
  private indicatorController: AbortController | undefined;
  private indicatorRenderer: ChartIndicatorRenderer | undefined;
  private indicatorResize = false;
  private indicatorRatio: number;
  private latestCloseAt: number | undefined;
  /** A live close is only a candidate until a saved-history read confirms the horizon. */
  private horizonCandidate: number | undefined;
  private horizonPending = false;
  private horizonRetry: ReturnType<typeof setTimeout> | undefined;
  private horizonRetries = 0;
  private live: ChartLiveClient | undefined;
  private liveStatus: ChartLiveStatus = { kind: "paused" };
  private liveTail: number | undefined;
  private liveDeferred = false;
  private precision = 2;
  private savedPositionRenderer: ChartSavedPositionPrimitive | undefined;
  private savedCausesRenderer: ChartSavedCausesPrimitive | undefined;
  private drawingsRenderer: ChartDrawingsPrimitive;
  private tool: ChartTool = "cursor";
  private drawings: ChartDrawing[] = [];
  private drawingAnchor: ChartDrawing["points"][number] | undefined;
  private drawingDefaults: ChartDrawingDefaults = {};
  private selectedDrawingId: string | null = null;
  private drawingDrag: { id: string; index: number; before: ChartDrawing[] } | undefined;
  private onZoom: ((time: number, price: number, viewport: ChartViewport) => void) | undefined;
  private onDrawings: ((drawings: ChartDrawing[]) => void) | undefined;
  private onToolDone: (() => void) | undefined;
  private onDrawingSelect: ((id: string | null) => void) | undefined;
  private readonly options: Omit<ChartAdapterOptions, "savedPosition" | "savedCauses">;

  constructor(
    private readonly host: HTMLElement,
    private readonly tooltip: HTMLElement,
    private readonly instrumentId: number,
    private readonly timeframe: ChartTimeframe,
    private readonly report: (status: ChartStatus) => void,
    options: ChartAdapterOptions = {},
  ) {
    // Saved facts belong solely to their detachable primitives, not the long-lived navigation options.
    const { savedPosition, savedCauses, ...navigationOptions } = options; this.options = navigationOptions;
    this.indicatorRatio = options.indicatorRatio ?? 0.25;
    this.exactRangeLocked = options.exactInitialView === true;
    this.exactMaxSpacing = this.exactRangeLocked ? Math.max(1, host.clientWidth) : 0;
    if (options.initialView) {
      const { from, to, priceRange } = options.initialView;
      if (!Number.isFinite(from) || !Number.isFinite(to) || from >= to || (priceRange && (!Number.isFinite(priceRange.min) || !Number.isFinite(priceRange.max) || priceRange.min >= priceRange.max))) throw new Error("Некорректный сохранённый вид графика.");
      const range = viewToLogical({ from, to }, bucketAt(from, timeframe), timeframe);
      if (options.exactInitialView && range.to - range.from + 1 < 1) throw new Error("Точное начальное окно графика выходит за допустимые границы.");
      this.view = options.exactInitialView ? { from, to } : logicalToView(zoomLogicalRange(range, 1), bucketAt(from, timeframe), timeframe);
      this.commitRange();
      this.manualPrice = priceRange ? { ...priceRange } : null;
      this.lastNotified = { from, to, priceRange: priceRange ? { ...priceRange } : null };
    }
    this.calendarAxis = new ChartCalendarAxis(timeframe, effectiveTimezone());
    this.chart = createChartEx(host, this.calendarAxis, {
      autoSize: true,
      layout: { attributionLogo: true, panes: { enableResize: false } },
      crosshair: { mode: CrosshairMode.Normal, vertLine: { style: LineStyle.Dashed, width: 1 }, horzLine: { style: LineStyle.Dashed, width: 1 } },
      // v5.3's default max spacing is half the width: opt-in exact windows must allow one full-width bar.
      timeScale: { timeVisible: true, secondsVisible: false, rightOffset: 4, minBarSpacing: 0.01, ...(options.exactInitialView ? { maxBarSpacing: this.exactMaxSpacing } : {}), lockVisibleTimeRangeOnResize: true, shiftVisibleRangeOnNewBar: false },
      handleScroll: { mouseWheel: false, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: false },
      handleScale: { mouseWheel: false, pinch: true, axisPressedMouseMove: { time: true, price: true }, axisDoubleClickReset: { time: true, price: false } },
    });
    this.candles = this.chart.addSeries(CandlestickSeries);
    this.volumes = this.chart.addSeries(HistogramSeries, { priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false }, 1);
    this.drawingsRenderer = new ChartDrawingsPrimitive(this.chart, this.candles, timeframe, () => this.domain, []);
    this.candles.attachPrimitive(this.drawingsRenderer);
    if (savedPosition) {
      const colors = chartColors(host);
      this.savedPositionRenderer = new ChartSavedPositionPrimitive(this.chart, this.candles, timeframe, () => this.domain, savedPosition, { target: colors.up, stop: colors.down, text: colors.text });
      this.candles.attachPrimitive(this.savedPositionRenderer);
    }
    if (savedCauses?.length) {
      const colors = chartColors(host);
      this.savedCausesRenderer = new ChartSavedCausesPrimitive(this.chart, this.candles, timeframe, () => this.domain, savedCauses, { line: colors.cause });
      this.candles.attachPrimitive(this.savedCausesRenderer);
    }
    this.chart.panes()[0]!.setStretchFactor(9);
    this.chart.panes()[1]!.setStretchFactor(1);
    this.candles.priceScale().applyOptions({ scaleMargins: { top: 0.15, bottom: 0.15 } });
    this.volumes.priceScale().applyOptions({ scaleMargins: { top: 0.05, bottom: 0 }, autoScale: true });
    this.refreshTheme(); this.refreshTimezone();
    const themeChanged = () => { if (this.canLoad()) this.refreshTheme(); else this.themeDirty = true; };
    const themeObserver = new MutationObserver(themeChanged);
    themeObserver.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme", "style", "class"] });
    const media = matchMedia("(prefers-color-scheme: dark)");
    media.addEventListener("change", themeChanged);
    this.cleanup.push(() => themeObserver.disconnect(), () => media.removeEventListener("change", themeChanged), subscribeInterfaceSettings(() => {
      if (this.canLoad()) this.refreshTimezone(); else this.timezoneDirty = true;
    }));

    this.chart.timeScale().subscribeVisibleLogicalRangeChange(this.rangeChanged);
    this.chart.timeScale().subscribeSizeChange(this.sizeChanged);
    this.cleanup.push(() => {
      this.chart.timeScale().unsubscribeVisibleLogicalRangeChange(this.rangeChanged);
      this.chart.timeScale().unsubscribeSizeChange(this.sizeChanged);
    });
    this.chart.subscribeCrosshairMove((event) => {
      if (!this.canLoad() || !event.point || event.point.x < 0 || event.point.y < 0) { this.tooltip.textContent = ""; return; }
      const hovered = typeof event.hoveredObjectId === "string" ? event.hoveredObjectId : undefined;
      const position = this.savedPositionRenderer?.describe(hovered);
      const cause = this.savedCausesRenderer?.describe(hovered);
      const time = event.time === undefined ? undefined : unixTime(event.time);
      const bar = time === undefined ? undefined : this.displayBar(time);
      const preliminary = time === undefined ? undefined : this.live?.book.get(time);
      const savedQuality = bar && (!preliminary || (!preliminary.confirmed && this.bars.has(preliminary.openAt))) ? describeChartBarQuality(bar) : "";
      const extra = time === undefined ? "" : this.indicatorRenderer?.tooltip(time, hovered);
      this.tooltip.textContent = [bar ? `${formatUnix(bar.openAt)} · O ${bar.open}  H ${bar.high}  L ${bar.low}  C ${bar.close} · Объём ${bar.volume}` : "", savedQuality, preliminary && !preliminary.confirmed ? "Предварительная свеча" : "", preliminary && !preliminary.complete ? "Неполный период" : "", cause, position, extra].filter(Boolean).join(" · ");
    });
    host.addEventListener("pointerdown", this.pointerDown, true);
    host.addEventListener("pointermove", this.toolPointerMove, true);
    host.addEventListener("mousedown", this.priceMouseDown, true);
    host.addEventListener("dblclick", this.doubleClick, true);
    host.addEventListener("wheel", this.wheel, { passive: false });
    host.addEventListener("lostpointercapture", this.pointerCancel);
    window.addEventListener("pointermove", this.pointerMove, true);
    window.addEventListener("pointerup", this.pointerUp);
    window.addEventListener("pointercancel", this.pointerCancel);
    window.addEventListener("blur", this.pointerCancel);
    document.addEventListener("visibilitychange", this.visibilityChanged);
    this.cleanup.push(() => {
      host.removeEventListener("pointerdown", this.pointerDown, true);
      host.removeEventListener("pointermove", this.toolPointerMove, true);
      host.removeEventListener("mousedown", this.priceMouseDown, true);
      host.removeEventListener("dblclick", this.doubleClick, true);
      host.removeEventListener("wheel", this.wheel);
      host.removeEventListener("lostpointercapture", this.pointerCancel);
      window.removeEventListener("pointermove", this.pointerMove, true);
      window.removeEventListener("pointerup", this.pointerUp);
      window.removeEventListener("pointercancel", this.pointerCancel);
      window.removeEventListener("blur", this.pointerCancel);
      document.removeEventListener("visibilitychange", this.visibilityChanged);
    });
  }

  setActive(active: boolean): void {
    this.active = active;
    if (!this.canLoad()) {
      this.stopLive();
      this.clearTimer(); this.wheelPending = false; this.loadAgain = false;
      this.cancelGesture(); this.controller?.abort(); this.indicatorController?.abort(); return;
    }
    if (this.themeDirty) { this.themeDirty = false; this.refreshTheme(); }
    if (this.timezoneDirty) { this.timezoneDirty = false; this.refreshTimezone(); }
    if (this.options.exactInitialView) this.exactRangeLocked = true;
    this.restoreView();
    this.schedule(0);
  }
  retry(): void { this.failure = undefined; this.schedule(0); }
  get screenCapacity(): number { return screenBuckets(this.chart.timeScale().width() || this.host.clientWidth); }
  retryIndicators(): void { this.indicatorController?.abort(); this.indicatorCoverage.clear(); this.indicatorFresh.clear(); this.indicatorFreshHorizons.clear(); this.indicatorHorizons.clear(); this.indicatorStatus = { kind: "idle" }; this.schedule(0); }
  retryLive(): void { this.stopLive(); this.ensureLive(); }
  setIndicators(indicators: readonly ChartIndicator[]): void {
    if (this.disposed) return;
    if (indicators.length > MAX_CHART_INDICATORS) throw new Error("Превышен лимит экземпляров индикаторов.");
    const key = (settings: readonly ChartIndicator[]) => settings.filter((item) => item.visible).map((item) => computationKey(item.computation)).sort().join(";");
    const changed = key(indicators) !== key(this.indicators);
    this.indicators = [...indicators];
    for (const key of this.indicatorCoverage.keys()) if (!indicators.some((item) => computationKey(item.computation) === key)) this.indicatorCoverage.delete(key);
    for (const key of this.indicatorFresh.keys()) if (!indicators.some((item) => computationKey(item.computation) === key)) this.indicatorFresh.delete(key);
    for (const key of this.indicatorFreshHorizons.keys()) if (!indicators.some((item) => computationKey(item.computation) === key)) this.indicatorFreshHorizons.delete(key);
    for (const key of this.indicatorHorizons.keys()) if (!indicators.some((item) => computationKey(item.computation) === key)) this.indicatorHorizons.delete(key);
    this.savedCausesRenderer?.setIndicators(indicators);
    // Deleted/reconfigured instances release their retained output; hidden instances may reuse it.
    if (this.indicatorResponse) this.indicatorResponse = { ...this.indicatorResponse, instances: this.indicatorResponse.instances.filter((entry) => indicators.some((item) => computationKey(item.computation) === computationKey(entry.instance))) };
    if (changed) { this.indicatorController?.abort(); this.indicatorStatus = { kind: "idle" }; }
    this.renderIndicators(this.indicatorResponse);
    if (changed) { this.emit(); this.schedule(0, false); }
  }
  setIndicatorRatio(ratio: number): void { this.indicatorRatio = ratio; this.indicatorRenderer?.setRatio(ratio); }
  setTools(tool: ChartTool, drawings: ChartDrawing[], onZoom: (time: number, price: number, viewport: ChartViewport) => void,
    onDrawings: (drawings: ChartDrawing[]) => void, onDone: () => void, defaults: ChartDrawingDefaults = {}, selectedId: string | null = null,
    onSelect?: (id: string | null) => void): void {
    if (this.disposed) return;
    const changed = tool !== this.tool;
    this.tool = tool; this.drawingDefaults = structuredClone(defaults); this.selectedDrawingId = selectedId;
    this.onZoom = onZoom; this.onDrawings = onDrawings; this.onToolDone = onDone; this.onDrawingSelect = onSelect;
    if (!this.drawingDrag) { this.drawings = structuredClone(drawings); this.drawingsRenderer.setDrawings(this.drawings); }
    this.drawingsRenderer.setSelected(selectedId);
    // Effects routinely refresh callbacks and server ACKs. Only a real tool change cancels an anchor.
    if (changed) { this.drawingAnchor = undefined; this.drawingsRenderer.setDraft(undefined); }
  }
  private renderIndicators(response: IndicatorResponse | undefined): void {
    if (!this.indicatorRenderer && this.indicators.some((item) => item.visible)) this.indicatorRenderer = new ChartIndicatorRenderer(this.chart, this.candles, this.timeframe, () => this.domain, this.indicatorRatio, (ratio) => { this.indicatorRatio = ratio; this.options.onIndicatorRatioChange?.(ratio); }, this.volumes);
    this.applying = true;
    try { if (this.indicatorRenderer?.update(this.indicators, response)) this.restoreView(); }
    finally { this.applying = false; }
  }
  resetPriceScale(): void {
    if (this.disposed) return;
    this.manualPrice = null;
    this.candles.priceScale().applyOptions({ autoScale: true });
    this.notifyView();
  }
  dispose(): void {
    if (this.disposed) return;
    this.disposed = true; this.active = false; this.clearTimer(); this.cancelGesture(); this.controller?.abort(); this.indicatorController?.abort();
    this.stopLive();
    for (const cleanup of this.cleanup) cleanup();
    if (this.savedPositionRenderer) { this.candles.detachPrimitive(this.savedPositionRenderer); this.savedPositionRenderer = undefined; }
    if (this.savedCausesRenderer) { this.candles.detachPrimitive(this.savedCausesRenderer); this.savedCausesRenderer = undefined; }
    this.candles.detachPrimitive(this.drawingsRenderer);
    this.indicatorRenderer?.dispose(); this.indicatorRenderer = undefined; this.indicatorResponse = undefined; this.indicatorCoverage.clear(); this.indicatorFresh.clear(); this.indicatorFreshHorizons.clear(); this.indicatorHorizons.clear(); this.indicators = [];
    this.chart.remove(); this.bars.clear(); this.covered = []; this.coverages = []; this.tooltip.textContent = "";
  }
  private canLoad(): boolean { return this.active && !this.disposed && !document.hidden; }
  private emit(): void {
    if (this.disposed) return;
    const history = this.loadingCandles && this.target && missingChartRanges(this.target, this.covered).length
      ? {
        loadedBuckets: bucketDistance(this.target.from, this.target.to, this.timeframe) - missingChartRanges(this.target, this.covered).reduce((total, range) => total + bucketDistance(range.from, range.to, this.timeframe), 0),
        totalBuckets: bucketDistance(this.target.from, this.target.to, this.timeframe),
      }
      : undefined;
    const coverage = this.targetCoverage();
    const emptyReason = coverage?.noTradeMinutes && !coverage.missingMinutes && !coverage.unknownRanges.length
      ? "В выбранном окне сохранено подтверждённое отсутствие торговли."
      : coverage?.missingMinutes ? "В выбранном окне отсутствуют сохранённые минуты."
        : coverage?.unknownRanges.length ? "В выбранном окне нет сохранённого подтверждения покрытия." : this.emptyReason;
    this.report({ kind: this.failure ? "error" : this.loadingCandles ? "loading" : "ready", count: this.bars.size + (this.live?.book.values().filter((entry) => !this.bars.has(entry.openAt) && this.domain && entry.openAt >= this.domain.from && entry.openAt < this.domain.to).length ?? 0), error: this.failure, emptyReason, ...(coverage ? { coverage } : {}), ...(history ? { history } : {}), indicators: this.indicatorStatus, live: this.liveStatus });
  }
  private targetCoverage(): ChartCoverage | undefined {
    const target = this.target;
    if (!target || missingChartRanges(target, this.covered).length) return undefined;
    const coverage: ChartCoverage = { status: "observed_only", missingMinutes: 0, noTradeMinutes: 0, incompleteBars: 0, unknownRanges: [] };
    const parts = this.coverages.filter(({ range }) => range.from < target.to && range.to > target.from).sort((a, b) => a.range.from - b.range.from);
    let cursor = target.from;
    for (const part of parts) {
      if (part.range.from !== cursor || part.range.to > target.to) return undefined;
      cursor = part.range.to;
      coverage.missingMinutes += part.coverage.missingMinutes;
      coverage.noTradeMinutes += part.coverage.noTradeMinutes;
      coverage.incompleteBars += part.coverage.incompleteBars;
      coverage.unknownRanges.push(...part.coverage.unknownRanges.filter((range) => range.from < target.to && range.to > target.from).map((range) => ({ from: Math.max(target.from, range.from), to: Math.min(target.to, range.to) })));
    }
    if (cursor !== target.to) return undefined;
    coverage.unknownRanges = mergeChartRanges(coverage.unknownRanges);
    return coverage;
  }
  private stopLive(): void { this.live?.dispose(); this.live = undefined; this.liveTail = undefined; this.liveDeferred = false; this.liveStatus = { kind: "paused" }; this.horizonCandidate = undefined; this.horizonPending = false; this.resetHorizonRetry(); }
  private resetHorizonRetry(): void {
    clearTimeout(this.horizonRetry);
    this.horizonRetry = undefined;
    this.horizonRetries = 0;
  }
  private flushLive(): void { if (this.liveDeferred && this.live && !this.dragging && !this.wheelPending) { this.liveDeferred = false; this.reconcileLive(this.live.book.values()); } }
  private ensureLive(): void {
    if (!this.options.live || this.live || !this.initialized || !this.canLoad()) return;
    const client = new ChartLiveClient({ instrumentId: this.instrumentId, timeframe: this.timeframe }, {
      snapshot: (entries, closedThrough) => { if (this.live === client && this.canLoad()) this.reconcileLive(entries, closedThrough); },
      candle: (entry) => { if (this.live === client && this.canLoad()) this.updateLive(entry); },
      status: (status) => { if (this.live === client && this.canLoad()) { this.liveStatus = status; this.emit(); } },
    }, typeof this.options.live === "function" ? this.options.live : undefined);
    this.live = client; client.start();
  }
  /** A newly closed live candle only proposes a horizon. The saved-history read confirms it;
   * the retained indicator layers are never cleared or rebuilt. */
  private advanceHorizon(closeAt: number | undefined): void {
    if (closeAt === undefined || !Number.isFinite(closeAt) || closeAt <= 0 || closeAt <= (this.latestCloseAt ?? -1)) return;
    if (closeAt > (this.horizonCandidate ?? 0)) this.resetHorizonRetry();
    this.horizonCandidate = Math.max(this.horizonCandidate ?? 0, closeAt);
    this.commitRange();
    if (!this.indicators.some((item) => item.visible)) return;
    if (this.dragging || this.wheelPending) { this.horizonPending = true; return; }
    this.schedule(0, false);
  }
  private displayBar(at: number): ChartBar | undefined {
    const live = this.live?.book.get(at);
    return live && (live.confirmed || !this.bars.has(at)) ? live : this.bars.get(at);
  }
  private liveRange(entry: ChartLiveCandle): ChartRange | undefined {
    if (!this.domain) return this.view ? undefined : { from: shiftBucket(entry.openAt, this.timeframe, -199), to: entry.closeAt };
    const following = this.liveTail !== undefined && this.view !== undefined && this.view.to >= this.liveTail;
    if (entry.openAt >= this.domain.to && !this.dragging && !this.wheelPending
      && (following || bucketDistance(this.domain.to, entry.openAt, this.timeframe) <= MAX_LIVE_CANDLES)) return { from: this.domain.from, to: entry.closeAt };
    return this.domain;
  }
  private followLive(entry: ChartLiveCandle): void {
    if (this.liveTail !== undefined && entry.openAt > this.liveTail && this.view && this.view.to >= this.liveTail && !this.dragging && !this.wheelPending) {
      const delta = bucketDistance(this.liveTail, entry.openAt, this.timeframe);
      const logical = viewToLogical(this.view, this.liveTail, this.timeframe);
      this.view = logicalToView({ from: logical.from + delta, to: logical.to + delta }, this.liveTail, this.timeframe); this.commitRange();
    }
    this.liveTail = Math.max(this.liveTail ?? entry.openAt, entry.openAt);
  }
  private reconcileLive(entries: readonly ChartLiveCandle[], closedThrough?: number): void {
    if (closedThrough !== undefined) this.advanceHorizon(closedThrough);
    const latest = entries.at(-1); if (!latest) { if (this.domain) this.applyBars([], this.domain, false); return; }
    const range = this.liveRange(latest); this.followLive(latest);
    this.commitRange();
    if (!range) return;
    // Rebuild once per bounded snapshot, removing obsolete provisional rows. A newer
    // closedThrough only proposes a horizon; the scheduler confirms it from saved history.
    this.applyBars(entries.filter((entry) => entry.confirmed && entry.openAt >= range.from && entry.openAt < range.to), range, !this.view);
  }
  private updateLive(entry: ChartLiveCandle): void {
    if (!entry.confirmed && this.bars.has(entry.openAt)) return;
    if (entry.openAt > (this.liveTail ?? -1)) this.advanceHorizon(entry.openAt);
    if (entry.confirmed) this.advanceHorizon(entry.closeAt);
    const range = this.liveRange(entry);
    if (!range || entry.openAt < range.from || entry.openAt >= range.to) { if (this.dragging || this.wheelPending) this.liveDeferred = true; return; }
    this.followLive(entry);
    this.commitRange();
    if (range.to !== this.domain?.to) { this.applyBars(entry.confirmed ? [entry] : [], range, !this.view); return; }
    if (entry.confirmed) this.bars.set(entry.openAt, entry);
    const visible = this.chart.timeScale().getVisibleLogicalRange(); const colors = chartColors(this.host);
    this.applying = true;
    try {
      const precision = Math.min(12, Math.max(this.precision, ...[entry.open, entry.high, entry.low, entry.close].map((value) => value.split(".")[1]?.length ?? 0)));
      if (precision !== this.precision) { this.precision = precision; this.candles.applyOptions({ priceFormat: { type: "price", precision, minMove: 10 ** -precision } }); }
      // historicalUpdate replaces an existing real/whitespace row, including a closed
      // correction. Volume is the source's latest cumulative value, never a delta.
      this.candles.update({ time: entry.openAt as UTCTimestamp, open: Number(entry.open), high: Number(entry.high), low: Number(entry.low), close: Number(entry.close) }, true);
      this.volumes.update({ time: entry.openAt as UTCTimestamp, value: Number(entry.volume), color: Number(entry.close) >= Number(entry.open) ? colors.up : colors.down }, true);
      if (!this.dragging && !this.wheelPending && this.view && this.domain) this.chart.timeScale().setVisibleLogicalRange(viewToLogical(this.view, this.domain.from, this.timeframe));
      else if (visible) this.chart.timeScale().setVisibleLogicalRange(visible);
      this.restorePrice();
    } finally { this.applying = false; }
  }
  private clearTimer(): void { if (this.timer !== undefined) clearTimeout(this.timer); this.timer = undefined; }
  private schedule(delay = 200, commit = true): void {
    this.clearTimer();
    if (!this.canLoad() || this.dragging || this.failure) return;
    this.timer = setTimeout(() => {
      this.timer = undefined; this.wheelPending = false;
      if (this.horizonPending) { this.horizonPending = false; this.commitRange(); }
      this.flushLive();
      if (commit) { this.commitRange(); this.notifyView(); }
      if (this.busy) this.loadAgain = true; else void this.load();
    }, delay);
  }
  private notifyView(): void {
    if (!this.view || !this.domain || !this.initialized || !this.canLoad() || this.dragging) return;
    // The workspace/API stores Unix seconds; fractional engine coordinates stay local to navigation.
    const view: ChartView = { from: Math.floor(this.view.from), to: Math.ceil(this.view.to), priceRange: this.manualPrice ? { ...this.manualPrice } : null };
    const last = this.lastNotified;
    if (last?.from === view.from && last.to === view.to && last.priceRange?.min === view.priceRange?.min && last.priceRange?.max === view.priceRange?.max) return;
    this.lastNotified = { ...view, priceRange: view.priceRange ? { ...view.priceRange } : null };
    this.options.onViewChange?.(view);
  }
  private restorePrice(): void {
    if (this.manualPrice) this.candles.priceScale().setVisibleRange({ from: this.manualPrice.min, to: this.manualPrice.max });
  }
  private restoreView(): void {
    if (!this.canLoad()) return;
    this.applying = true;
    try {
      if (this.options.exactInitialView) {
        const maxSpacing = Math.max(1, this.host.clientWidth, this.chart.timeScale().width());
        if (maxSpacing !== this.exactMaxSpacing) { this.exactMaxSpacing = maxSpacing; this.chart.timeScale().applyOptions({ maxBarSpacing: maxSpacing }); }
      }
      if (this.view && this.domain) this.chart.timeScale().setVisibleLogicalRange(viewToLogical(this.view, this.domain.from, this.timeframe));
      this.restorePrice();
    } finally { this.applying = false; }
  }
  private readonly sizeChanged = () => {
    if (this.options.exactInitialView && !this.dragging && !this.wheelPending) this.exactRangeLocked = true;
    this.restoreView();
  };
  private readonly visibilityChanged = () => this.setActive(this.active);
  private overPriceAxis(event: MouseEvent): boolean {
    return event.clientX - this.host.getBoundingClientRect().left >= this.chart.timeScale().width();
  }
  private readonly priceMouseDown = (event: MouseEvent) => {
    // Keep native price-axis hover cursor, but own its scaling rather than the engine's cursor anchor.
    const region = this.indicatorRenderer?.region(event.clientY);
    if (event.button === 0 && this.canLoad() && (region === "blocked-resize" || (region !== "resize" && this.overPriceAxis(event)))) { event.preventDefault(); event.stopPropagation(); }
  };
  private readonly doubleClick = (event: MouseEvent) => {
    if (this.options.exactInitialView && this.canLoad() && !this.overPriceAxis(event)) this.exactRangeLocked = false;
    if (this.canLoad() && this.overPriceAxis(event)) {
      event.preventDefault(); event.stopPropagation();
      if (!this.indicatorRenderer || this.indicatorRenderer.region(event.clientY) === "price") this.resetPriceScale();
    }
  };
  private toolPoint(event: MouseEvent): { time: number; price: number; viewport: ChartViewport } | undefined {
    if (!this.domain || this.overPriceAxis(event)) return;
    const bounds = this.host.getBoundingClientRect(); const x = event.clientX - bounds.left; const y = event.clientY - bounds.top;
    if (x < 0 || y < 0 || x >= this.chart.timeScale().width() || y >= this.chart.panes()[0]!.getHeight()) return;
    // v5.3 coordinateToLogical snaps to a bar. Interpolate between two public exact
    // coordinates so clicks retain their sub-candle UTC anchor, including 1w/1M buckets.
    const scale = this.chart.timeScale(); const x0 = scale.logicalToCoordinate(0 as Logical); const x1 = scale.logicalToCoordinate(1 as Logical);
    const logical = x0 === null || x1 === null || x0 === x1 ? null : (x - x0) / (x1 - x0);
    const price = this.candles.coordinateToPrice(y);
    const visible = this.candles.priceScale().getVisibleRange();
    if (logical === null || price === null || !visible || !Number.isFinite(logical) || !Number.isFinite(price)) return;
    const time = Math.round(timeAtLogical(logical, this.domain.from, this.timeframe));
    if (!Number.isSafeInteger(time) || time < 0 || time > 4_102_444_800 || !Number.isFinite(visible.from) || !Number.isFinite(visible.to) || visible.from >= visible.to) return;
    const view = this.view ?? logicalToView(this.chart.timeScale().getVisibleLogicalRange() ?? { from: logical - 1, to: logical + 1 }, this.domain.from, this.timeframe);
    return { time, price, viewport: { from: Math.floor(view.from), to: Math.ceil(view.to), priceRange: { min: visible.from, max: visible.to } } };
  }
  private makeDrawing(kind: ChartDrawingKind, first: ChartDrawing["points"][number], second = first, id = randomRequestId()): ChartDrawing {
    const style = structuredClone(this.drawingDefaults[kind] ?? defaultDrawingStyle(kind));
    let points = kind === "horizontal" || kind === "horizontalRay" ? [first] : [first, second];
    if (kind === "shortPosition" || kind === "longPosition") {
      const distance = Math.max(Math.abs(second.price - first.price), Math.max(Math.abs(first.price) * 1e-8, 1e-8));
      const direction = kind === "shortPosition" ? -1 : 1;
      points = [first, { time: Math.min(4_102_444_800, Math.max(first.time + 1, second.time)), price: first.price + direction * distance }, { time: first.time, price: first.price - direction * distance }];
    }
    return { id, kind, points, ...style };
  }
  private drawingHit(event: MouseEvent): { id: string; handle?: number } | undefined {
    const bounds = this.host.getBoundingClientRect(); const hit = this.drawingsRenderer.hitTest(event.clientX - bounds.left, event.clientY - bounds.top);
    if (!hit?.externalId?.startsWith("drawing:")) return;
    const payload = hit.externalId.slice("drawing:".length); const marker = payload.lastIndexOf(":handle:");
    if (marker < 0) return { id: payload };
    const handle = Number(payload.slice(marker + ":handle:".length));
    return Number.isSafeInteger(handle) ? { id: payload.slice(0, marker), handle } : { id: payload };
  }
  private selectDrawing(id: string | null): void {
    this.selectedDrawingId = id; this.drawingsRenderer.setSelected(id); this.onDrawingSelect?.(id);
  }
  private publishDrawings(drawings: ChartDrawing[]): void {
    this.drawings = structuredClone(drawings); this.drawingsRenderer.setDrawings(this.drawings); this.onDrawings?.(structuredClone(this.drawings));
  }
  private moveDrawingAnchor(drawing: ChartDrawing, index: number, point: ChartDrawing["points"][number]): ChartDrawing {
    const next = structuredClone(drawing); const [oldEntry, oldTarget, oldStop] = next.points;
    if ((next.kind === "shortPosition" || next.kind === "longPosition") && oldEntry && oldTarget && oldStop) {
      const direction = next.kind === "shortPosition" ? -1 : 1;
      if (index === 0) {
        const targetDistance = Math.abs(oldTarget.price - oldEntry.price); const stopDistance = Math.abs(oldStop.price - oldEntry.price);
        next.points[0] = point; next.points[1] = { time: Math.min(4_102_444_800, Math.max(point.time + 1, oldTarget.time)), price: point.price + direction * targetDistance }; next.points[2] = { time: point.time, price: point.price - direction * stopDistance };
      } else if (index === 1) {
        const distance = Math.max(Math.abs(point.price - oldEntry.price), Math.max(Math.abs(oldEntry.price) * 1e-8, 1e-8));
        next.points[1] = { time: Math.min(4_102_444_800, Math.max(oldEntry.time + 1, point.time)), price: oldEntry.price + direction * distance };
      } else if (index === 2) {
        const distance = Math.max(Math.abs(point.price - oldEntry.price), Math.max(Math.abs(oldEntry.price) * 1e-8, 1e-8));
        next.points[2] = { time: oldEntry.time, price: oldEntry.price - direction * distance };
      }
      return next;
    }
    if (index >= 0 && index < next.points.length) next.points[index] = point;
    return next;
  }
  private readonly toolPointerMove = (event: PointerEvent) => {
    if (!this.drawingAnchor || this.tool === "cursor" || this.tool === "zoom" || this.tool === "erase" || this.tool === "horizontal" || this.tool === "horizontalRay") return;
    const point = this.toolPoint(event); if (!point) return;
    this.drawingsRenderer.setDraft(this.makeDrawing(this.tool, this.drawingAnchor, { time: point.time, price: point.price }, "preview"));
  };
  private readonly pointerDown = (event: PointerEvent) => {
    if (event.button !== 0 || this.dragging || !this.canLoad()) return;
    if (this.tool !== "cursor") {
      const point = this.toolPoint(event); if (!point) return;
      event.preventDefault(); event.stopPropagation();
      if (this.tool === "zoom") { this.onZoom?.(point.time, point.price, point.viewport); this.onToolDone?.(); return; }
      if (this.tool === "erase") {
        const hit = this.drawingHit(event);
        if (hit) {
          const next = this.drawings.filter((drawing) => drawing.id !== hit.id);
          if (next.length !== this.drawings.length) { this.publishDrawings(next); if (this.selectedDrawingId === hit.id) this.selectDrawing(null); this.onToolDone?.(); }
        }
        return;
      }
      const anchor = { time: point.time, price: point.price };
      if (this.tool === "horizontal" || this.tool === "horizontalRay") {
        const drawing = this.makeDrawing(this.tool, anchor); this.publishDrawings([...this.drawings, drawing]); this.selectDrawing(drawing.id); this.onToolDone?.(); return;
      }
      if (!this.drawingAnchor) { this.drawingAnchor = anchor; this.drawingsRenderer.setDraft(this.makeDrawing(this.tool, anchor, anchor, "preview")); return; }
      const drawing = this.makeDrawing(this.tool, this.drawingAnchor, anchor); this.drawingAnchor = undefined; this.drawingsRenderer.setDraft(undefined);
      this.publishDrawings([...this.drawings, drawing]); this.selectDrawing(drawing.id); this.onToolDone?.(); return;
    }
    const drawingHit = this.drawingHit(event);
    if (drawingHit) {
      event.preventDefault(); event.stopPropagation(); this.selectDrawing(drawingHit.id);
      if (drawingHit.handle !== undefined) {
        this.drawingDrag = { id: drawingHit.id, index: drawingHit.handle, before: structuredClone(this.drawings) };
        this.dragging = true; this.pointerId = event.pointerId; this.wheelPending = false; this.clearTimer();
        if (Number.isInteger(event.pointerId) && this.host.setPointerCapture) this.host.setPointerCapture(event.pointerId);
      }
      return;
    }
    if (this.selectedDrawingId !== null) this.selectDrawing(null);
    const region = this.indicatorRenderer?.region(event.clientY);
    if (region === "blocked-resize" || (this.overPriceAxis(event) && region && region !== "price" && region !== "resize")) { event.preventDefault(); event.stopPropagation(); return; }
    if (region === "resize") {
      this.dragging = true; this.indicatorResize = true; this.pointerId = event.pointerId;
      this.wheelPending = false; this.clearTimer(); this.indicatorRenderer?.beginResize(); return;
    }
    this.gestureView = this.view ? { ...this.view } : undefined;
    this.priceGesture = this.overPriceAxis(event);
    if (!this.priceGesture) this.indicatorController?.abort();
    if (this.options.exactInitialView && !this.priceGesture) this.exactRangeLocked = false;
    this.dragging = true; this.wheelPending = false; this.clearTimer();
    this.pointerId = event.pointerId;
    // The engine owns field dragging and its document-level mouse handlers. Only our
    // manual price gesture captures the pointer; outside field release is observed on window.
    if (this.priceGesture) {
      if (Number.isInteger(event.pointerId) && this.host.setPointerCapture) this.host.setPointerCapture(event.pointerId);
      event.preventDefault(); event.stopPropagation();
    }
    if (this.priceGesture || !region || region === "price") {
      const range = this.candles.priceScale().getVisibleRange();
      const height = this.chart.panes()[0]!.getHeight();
      if (range && event.clientY - this.host.getBoundingClientRect().top < height) {
        this.priceStart = { y: event.clientY, height, range: { min: range.from, max: range.to }, previous: this.manualPrice ? { ...this.manualPrice } : null };
      }
    }
  };
  private readonly pointerMove = (event: PointerEvent) => {
    if (this.drawingDrag && this.dragging && this.canLoad() && (this.pointerId === undefined || event.pointerId === this.pointerId)) {
      const point = this.toolPoint(event); if (!point) return;
      const index = this.drawings.findIndex((drawing) => drawing.id === this.drawingDrag!.id); if (index < 0) return;
      const next = structuredClone(this.drawings); next[index] = this.moveDrawingAnchor(next[index]!, this.drawingDrag.index, { time: point.time, price: point.price });
      this.drawings = next; this.drawingsRenderer.setDrawings(next); event.preventDefault(); event.stopPropagation(); return;
    }
    if (!this.dragging || !this.priceStart || !this.canLoad() || (this.pointerId !== undefined && event.pointerId !== this.pointerId)) return;
    const delta = event.clientY - this.priceStart.y;
    if (this.priceGesture) { event.preventDefault(); event.stopPropagation(); }
    else if (delta === 0 && !this.manualPrice) return;
    const { range, height } = this.priceStart;
    const shift = delta * (range.max - range.min) / height;
    this.manualPrice = this.priceGesture ? centeredPriceRange(range, delta, height) : { min: range.min + shift, max: range.max + shift };
    this.restorePrice();
  };
  private releasePointer(): void {
    const pointerId = this.pointerId; this.pointerId = undefined;
    if (pointerId !== undefined && this.host.hasPointerCapture?.(pointerId)) this.host.releasePointerCapture(pointerId);
  }
  private readonly pointerUp = (event: PointerEvent) => {
    if (!this.dragging || (this.pointerId !== undefined && event.pointerId !== this.pointerId)) return;
    if (this.drawingDrag) {
      this.drawingDrag = undefined; this.dragging = false; this.releasePointer(); this.onDrawings?.(structuredClone(this.drawings)); return;
    }
    if (this.indicatorResize) {
      this.indicatorResize = false; this.dragging = false; this.releasePointer();
      this.indicatorRenderer?.finishResize(); return; // Divider is not a time/view gesture.
    }
    const priceGesture = this.priceGesture;
    // The native field drag also scrolls the unlocked price scale after pointerMove.
    // Commit the range actually displayed by the engine, not the earlier pointer sample.
    if (!priceGesture && this.priceStart && this.manualPrice) {
      const displayed = this.candles.priceScale().getVisibleRange();
      if (displayed) this.manualPrice = { min: displayed.from, max: displayed.to };
    }
    this.dragging = false; this.priceGesture = false; this.priceStart = undefined; this.gestureView = undefined; this.releasePointer();
    this.flushLive();
    if (priceGesture) {
      this.notifyView();
      if (this.target && missingChartRanges(this.target, this.covered).length > 0) this.schedule(0, false);
    } else this.schedule(0);
  };
  private cancelGesture(): void {
    if (!this.dragging) return;
    if (this.drawingDrag) {
      this.drawings = this.drawingDrag.before; this.drawingsRenderer.setDrawings(this.drawings); this.drawingDrag = undefined; this.dragging = false; this.releasePointer(); return;
    }
    if (this.indicatorResize) {
      this.indicatorResize = false; this.dragging = false; this.releasePointer(); this.indicatorRenderer?.cancelResize(); return;
    }
    if (this.gestureView) this.view = this.gestureView;
    if (this.priceStart) {
      this.manualPrice = this.priceStart.previous;
      if (!this.manualPrice) this.candles.priceScale().applyOptions({ autoScale: true });
    }
    this.dragging = false; this.priceGesture = false; this.priceStart = undefined; this.gestureView = undefined; this.releasePointer();
    if (this.options.exactInitialView) this.exactRangeLocked = true;
    this.restoreView();
    if (this.horizonPending) this.schedule(0, false);
  }
  private readonly pointerCancel = (event: Event) => {
    // A normal release also emits lostpointercapture, after pointerUp committed its plan.
    if (event.type === "lostpointercapture" && !this.dragging) return;
    if ("pointerId" in event && this.pointerId !== undefined && event.pointerId !== this.pointerId) return;
    const wasResize = this.indicatorResize; const wasDrawing = this.drawingDrag !== undefined;
    this.clearTimer(); this.wheelPending = false; this.cancelGesture();
    // Resume the previously committed target, not the cancelled drag's intermediate window.
    if (this.canLoad() && !wasResize && !wasDrawing) this.schedule(0, false);
  };
  private readonly wheel = (event: WheelEvent) => {
    if (!this.canLoad() || this.dragging || this.overPriceAxis(event) || event.deltaY === 0) return;
    const scale = this.chart.timeScale();
    const range = this.view && this.domain ? viewToLogical(this.view, this.domain.from, this.timeframe) : scale.getVisibleLogicalRange();
    if (!range || !this.domain || scale.width() <= 0) return;
    if (this.options.exactInitialView) this.exactRangeLocked = false;
    this.indicatorController?.abort();
    event.preventDefault();
    // coordinateToLogical rounds in v5.3. Interpolate public logicalToCoordinate instead.
    const x = Math.max(0, Math.min(scale.width() - 1, event.clientX - this.host.getBoundingClientRect().left));
    const x0 = scale.logicalToCoordinate(0 as Logical); const x1 = scale.logicalToCoordinate(1 as Logical);
    const rendered = scale.getVisibleLogicalRange();
    const fraction = rendered && x0 !== null && x1 !== null && x1 !== x0
      ? (rendered.to + 0.5 - (x - x0) / (x1 - x0)) / (rendered.to - rendered.from + 1) : (scale.width() - 1 - x) / scale.width();
    const anchor = event.ctrlKey ? range.to + 0.5 - fraction * (range.to - range.from + 1) : range.to;
    const delta = event.deltaY * (event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? this.host.clientHeight : 1);
    const factor = Math.exp(Math.max(-1, Math.min(1, delta / 500)));
    // Logical ranges describe bar edges; logicalToCoordinate uses centers, half a bar left.
    const next = zoomLogicalRange(range, factor, event.ctrlKey ? anchor - 0.5 : range.to);
    this.view = logicalToView(next, this.domain.from, this.timeframe);
    this.wheelPending = true; this.restoreView(); this.schedule(200); this.emit();
  };
  private readonly rangeChanged = (range: LogicalRange | null) => {
    if (!range || this.applying || !this.initialized || !this.domain || !this.canLoad() || this.priceGesture || this.indicatorResize) return;
    const wanted = this.view ? viewToLogical(this.view, this.domain.from, this.timeframe) : undefined;
    if (wanted && Math.abs(wanted.from - range.from) < 0.00001 && Math.abs(wanted.to - range.to) < 0.00001) return;
    // Exact contexts own their current UTC range across passive engine layout callbacks. A real
    // field/axis gesture unlocks native navigation; resize/reactivation lock the resulting view, not the initial one.
    if (this.options.exactInitialView && this.exactRangeLocked && wanted) { this.restoreView(); return; }
    this.indicatorController?.abort();
    this.view = logicalToView(range, this.domain.from, this.timeframe);
    this.schedule();
  };
  private commitRange(): void {
    if (!this.view) return;
    this.target = chartRequestRange(this.view, this.timeframe);
    // Do not request pages that the bounded candle cache would immediately evict.
    if (this.target && bucketDistance(this.target.from, this.target.to, this.timeframe) > MAX_CACHED_BUCKETS) {
      this.target = { from: shiftBucket(this.target.to, this.timeframe, -MAX_CACHED_BUCKETS), to: this.target.to };
    }
  }
  private async load(): Promise<void> {
    if (this.busy || !this.canLoad() || this.dragging) return;
    this.busy = true; this.loadAgain = false;
    this.loadingCandles = (!this.initialized && !this.view) || (this.target !== undefined && missingChartRanges(this.target, this.covered).length > 0);
    this.emit();
    const controller = new AbortController(); this.controller = controller;
    try {
      if (!this.initialized && !this.view) {
        const page = await this.readBars(this.timeframe, undefined, controller.signal, this.screenCapacity);
        if (!page || controller.signal.aborted || !this.canLoad()) return;
        if (page.latestCloseAt !== undefined && page.latestCloseAt > 0 && (this.latestCloseAt === undefined || page.latestCloseAt > this.latestCloseAt)) this.latestCloseAt = page.latestCloseAt;
        this.initialized = true;
        this.emptyReason = page.coverage.status === "no_closed_bucket" ? "Для этого таймфрейма ещё нет закрытой свечи." : page.coverage.status === "no_saved_history" ? "У инструмента нет сохранённой истории." : undefined;
        this.coverages = page.range ? [{ range: page.range, coverage: page.coverage }] : [];
        if (page.range) {
          this.covered = [page.range]; this.target = page.range;
          this.applyBars(page.bars, page.range, true); this.notifyView();
          if (this.view) {
            const visible = chartRequestRange(this.view, this.timeframe);
            if (visible) this.target = { from: Math.max(page.range.from, visible.from), to: Math.min(page.range.to, visible.to) };
          }
        }
      } else if (!this.initialized) {
        // A restored UTC window is the first target: never fetch latest and then jump back.
        this.initialized = true;
      }
      // TODO(chart-snapshot): the first API slice guards each response, but does not pin a
      // shared snapshot across disjoint window reads. Add compatible read-version negotiation
      // with the server before claiming snapshot-stable cross-page history.
      // Sequential small pages; the next request is gated again after every await/gesture.
      while (this.target && this.canLoad() && !this.dragging && !this.wheelPending && !controller.signal.aborted) {
        const missing = missingChartRanges(this.target, this.covered)[0];
        if (!missing) break;
        const pageSize = this.timeframe === "1M" ? 50 : CHART_PAGE_BUCKETS;
        const page = { from: missing.from, to: Math.min(missing.to, shiftBucket(missing.from, this.timeframe, pageSize)) };
        const result = await this.readBars(this.timeframe, page, controller.signal);
        if (!result || controller.signal.aborted || !this.canLoad()) return;
        if (result.range?.from !== page.from || result.range.to !== page.to) throw new Error("Сервер не подтвердил полное запрошенное окно графика.");
        this.covered = mergeChartRanges([...this.covered, result.range]);
        this.coverages.push({ range: result.range, coverage: result.coverage });
        if (result.latestCloseAt !== undefined && result.latestCloseAt > 0 && result.latestCloseAt > (this.latestCloseAt ?? -1)) this.latestCloseAt = result.latestCloseAt;
        this.applyBars(result.bars, result.range, false); this.emit();
      }
      this.ensureLive();
      // One metadata-only raw read per load confirms the knowledge horizon: the initial value for
      // historical views without latestAnchor, and a live-proposed candidate that may arrive before
      // the saved-history page proving it. Indicators only ever use this confirmed horizon, and the
      // read belongs to the navigation controller, so a passive range callback cannot abort it.
      const horizonCandidate = this.horizonCandidate;
      if (this.indicators.some((item) => item.visible) && this.target
        && (this.latestCloseAt === undefined || (horizonCandidate !== undefined && horizonCandidate > this.latestCloseAt))) {
        let latest: ChartBarsPage | undefined;
        try {
          latest = await this.readBars("1m", undefined, controller.signal, 1);
        } catch {
          // Horizon confirmation is best-effort; the next live close retries it and the
          // already drawn indicators remain on the last proven saved horizon.
        }
        if (controller.signal.aborted || !this.canLoad()) return;
        if (latest?.latestCloseAt !== undefined && latest.latestCloseAt > 0 && latest.latestCloseAt > (this.latestCloseAt ?? -1)) this.latestCloseAt = latest.latestCloseAt;
        // A successful history read can still lag the live close. Never displace navigation work.
        if (latest !== undefined && horizonCandidate !== undefined && this.horizonCandidate === horizonCandidate) {
          if ((this.latestCloseAt ?? -1) >= horizonCandidate) {
            this.horizonCandidate = undefined;
            this.resetHorizonRetry();
          } else if (this.horizonRetry === undefined && this.horizonRetries < 4) {
            this.horizonRetry = setTimeout(() => {
              this.horizonRetry = undefined;
              if (this.timer === undefined && !this.busy && !this.wheelPending && this.indicators.some(item => item.visible)) this.schedule(0, false);
            }, 500 * 2 ** this.horizonRetries++);
          }
        }
        if (this.latestCloseAt === undefined) {
          this.indicatorStatus = latest === undefined ? { kind: "idle" } : { kind: "error", error: "Нет подтверждённого горизонта сохранённых минут для индикаторов." };
          return;
        }
      }
      // A pending timer owns the next pass even before it can set loadAgain.
      if (this.timer === undefined && !this.loadAgain && this.target && !missingChartRanges(this.target, this.covered).length && !this.dragging && !this.wheelPending && this.canLoad() && !controller.signal.aborted) void this.loadIndicators(controller.signal);
    } catch (error) {
      if (!controller.signal.aborted) this.failure = error instanceof Error ? error.message : "Не удалось загрузить график.";
    } finally {
      this.busy = false; this.loadingCandles = false;
      if (this.controller === controller) this.controller = undefined;
      this.emit();
      if ((this.loadAgain || controller.signal.aborted) && this.canLoad() && !this.dragging && !this.wheelPending && !this.failure) this.schedule(0);
    }
  }
  private async readBars(timeframe: ChartTimeframe, range: ChartRange | undefined, signal: AbortSignal, limit?: number) {
    const target = this.target;
    for (let attempt = 0; ; attempt++) {
      try { return await getChartBars(this.instrumentId, timeframe, range, signal, limit); }
      catch (error) {
        if (!historyChanged(error)) throw error;
        if (signal.aborted || attempt >= 3) return;
        await historyBackoff(attempt, signal);
        if (signal.aborted || !this.canLoad() || this.dragging || this.wheelPending || this.target !== target) return;
      }
    }
  }
  /** Incremental layer maintenance. Pages merge by stable ID into the retained result; a page
   * owns only objects originating in its own [from,to) interval. The old layer stays visible
   * while a replacement window loads and is never removed by a transient read error. */
  private async loadIndicators(parentSignal: AbortSignal): Promise<void> {
    const requested = this.indicators.filter((item) => item.visible).map((item) => item.computation);
    if (!requested.length || !this.target || this.latestCloseAt === undefined) { this.indicatorStatus = { kind: "idle" }; return; }
    const target = { ...this.target };
    const controller = new AbortController(); this.indicatorController?.abort(); this.indicatorController = controller;
    const signal = AbortSignal.any([controller.signal, parentSignal]);
    const current = () => this.indicatorController === controller && !signal.aborted && this.canLoad() && !this.wheelPending;
    try {
      if (!current()) return;
      const scope = { instrumentId: this.instrumentId, timeframe: this.timeframe, ...target, asOf: this.latestCloseAt };
      // Retain every published result. New pages replace only their own interval and update
      // existing objects by ID, so a reload never blanks the layer.
      const results: IndicatorResult[] = this.indicatorResponse ? [...this.indicatorResponse.instances] : [];
      const pending = requested.filter((instance) => !results.some((entry) => computationKey(entry.instance) === computationKey(instance)) || this.indicatorRanges(instance, target, scope).length);
      const errors: string[] = [];
      // A fresh layer announces preparation; an incremental refresh keeps the ready summary
      // and does not toggle the status line (and the chart layout) on every live horizon.
      if (pending.some((instance) => !results.some((entry) => computationKey(entry.instance) === computationKey(instance)))) {
        this.indicatorStatus = { kind: "loading" }; this.emit();
      }
      const publish = () => {
        this.indicatorResponse = { scope, instances: [...results] };
        this.renderIndicators(this.indicatorResponse);
      };
      const loadLayer = async (instance: IndicatorComputation): Promise<void> => {
        const key = computationKey(instance);
        const local = instance.definitionId === "rsi-wilder" || instance.definitionId === "rsi-divergence";
        // Keep the canonical warmup on the server. Only the right edge is bounded;
        // rays and imbalances still need confirmations beyond the visible window.
        const asOf = local ? Math.min(scope.asOf, target.to) : scope.asOf;
        if (!results.some((entry) => computationKey(entry.instance) === key)) {
          this.indicatorCoverage.delete(key); this.indicatorFresh.delete(key); this.indicatorHorizons.delete(key);
        }
        if (this.indicatorFreshHorizons.get(key) !== asOf) {
          this.indicatorFresh.delete(key); this.indicatorFreshHorizons.set(key, asOf);
        }
        const ranges = this.indicatorRanges(instance, target, scope);
        for (const window of ranges) for (let from = window.from; from < window.to;) {
          const to = Math.min(window.to, shiftBucket(from, this.timeframe, this.timeframe === "1M" ? 50 : 1000));
          const response = await requestChartIndicators({ ...scope, asOf, from, to }, [instance], signal);
          if (!current()) return;
          const page = response.instances[0]!;
          const index = results.findIndex((value) => computationKey(value.instance) === key);
          const previous = index >= 0 ? results[index] : undefined;
          const previousHorizon = this.indicatorHorizons.get(key);
          // A different manifest at the same knowledge horizon means the source history
          // changed. Keep the old layer visible and retry the whole affected window; the
          // emptied coverage lets the retry replace the stale interval without a blank flash.
          if (previous && previousHorizon === asOf && previous.sourceManifestId && page.sourceManifestId
            && previous.sourceManifestId !== page.sourceManifestId) throw new Error("chart_source_changed");
          const domain = this.domain ?? target;
          const { result, changed } = mergeIndicatorPage(previous, page, { from, to }, domain);
          const items = (result.triangles ?? []).reduce((count, triangle) => count + 1 + triangle.touches.length + (triangle.pole ? 1 : 0), 0);
          if (items > MAX_INDICATOR_ITEMS || (result.imbalanceSegments?.length ?? 0) > MAX_INDICATOR_ITEMS || (result.zones?.length ?? 0) > MAX_INDICATOR_ITEMS || result.objects.length > 32768 || result.events.length > 32768) throw new Error("Слишком много объектов индикатора для текущего окна.");
          if (index < 0) results.push(result); else results[index] = result;
          // The knowledge cursor advances only when this page covers the gap from the cursor,
          // or when earlier fresh pages at the same asOf already covered that gap.
          const freshBefore = this.indicatorFresh.get(key) ?? [];
          const gapCovered = previousHorizon === undefined || from <= previousHorizon || missingChartRanges({ from: previousHorizon, to: from }, freshBefore).length === 0;
          if (previousHorizon === undefined) this.indicatorHorizons.set(key, asOf);
          else if (gapCovered) this.indicatorHorizons.set(key, Math.min(Math.max(previousHorizon, to), asOf));
          this.indicatorCoverage.set(key, mergeChartRanges([...(this.indicatorCoverage.get(key) ?? []), { from, to }]).map((range) => ({ from: Math.max(domain.from, range.from), to: Math.min(domain.to, range.to) })).filter((range) => range.from < range.to));
          this.indicatorFresh.set(key, mergeChartRanges([...(this.indicatorFresh.get(key) ?? []), { from, to }]).map((range) => ({ from: Math.max(domain.from, range.from), to: Math.min(domain.to, range.to) })).filter((range) => range.from < range.to));
          if (changed || this.indicatorResponse?.scope.asOf !== scope.asOf) publish();
          from = to;
        }
      };
      // The server shares four permits with candles. Publish each page immediately,
      // reserving at least one permit for navigation rather than awaiting a batch.
      let waiting = false;
      const worker = async () => {
        while (current()) {
          const instance = pending.shift(); if (!instance) return;
          const key = computationKey(instance);
          for (let attempt = 0; current(); attempt++) {
            try { await loadLayer(instance); break; }
            catch (error) {
              if (!current()) return;
              const changed = historyChanged(error);
              // The shared request pool may be busy while candles load; the increment is
              // idempotent, so retry it with the same backoff instead of surfacing an error.
              const busy = !changed && indicatorBusy(error);
              if (!changed && !busy) {
                errors.push(`${indicatorName(instance.definitionId)}: ${error instanceof Error ? error.message : "Не удалось прочитать индикатор."}`);
                break;
              }
              if (changed) {
                // Keep the already drawn result. A changed source retries the affected window.
                this.indicatorCoverage.delete(key);
                this.indicatorFresh.delete(key);
                this.indicatorHorizons.delete(key);
              }
              if (attempt >= 3) {
                if (changed) waiting = true;
                else errors.push(`${indicatorName(instance.definitionId)}: ${error instanceof Error ? error.message : "Не удалось прочитать индикатор."}`);
                break;
              }
              await historyBackoff(attempt, signal);
            }
          }
        }
      };
      await Promise.all(Array.from({ length: Math.min(3, pending.length) }, worker));
      if (!current()) return;
      const summaries = results.filter((entry) => requested.some((instance) => computationKey(entry.instance) === computationKey(instance))).map((entry) => `${indicatorName(entry.instance.definitionId)}: ${qualityLabel(entry.quality)}`);
      this.indicatorStatus = errors.length ? { kind: "error", error: errors.join(" · "), summaries } : { kind: waiting ? "idle" : "ready", summaries };
    } catch (error) {
      if (current()) {
        this.indicatorStatus = { kind: "error", error: error instanceof Error ? error.message : "Не удалось прочитать индикаторы." };
      }
    } finally { if (this.indicatorController === controller) { this.indicatorController = undefined; this.emit(); } }
  }
  /** Missing visible ranges plus the knowledge increment since this layer's last refresh.
   * A layer whose own calculation period has not closed a new candle is not re-requested, and
   * the visible but un-closed tail (open candle, right margin) is never requested as coverage. */
  private indicatorRanges(instance: IndicatorComputation, target: ChartRange, scope: IndicatorScope): ChartRange[] {
    const key = computationKey(instance);
    const local = instance.definitionId === "rsi-wilder" || instance.definitionId === "rsi-divergence";
    const asOf = local ? Math.min(scope.asOf, target.to) : scope.asOf;
    const previousHorizon = this.indicatorHorizons.get(key);
    const due = previousHorizon !== undefined && asOf > previousHorizon && indicatorDue(instance, previousHorizon, asOf, this.timeframe);
    // Right edge of what a coverage page may contain. A fresh layer requests its whole window so
    // the server owns even an empty result; afterwards coverage stops at the layer's closed
    // knowledge (until its own period closes: at the previous horizon) and the un-closed tail
    // is left to the increment.
    const closedTo = previousHorizon === undefined ? Number.POSITIVE_INFINITY : bucketAt(due ? asOf : previousHorizon, this.timeframe);
    const ranges = missingChartRanges(target, this.indicatorCoverage.get(key) ?? [])
      .map((range) => ({ from: range.from, to: Math.min(range.to, closedTo) })).filter((range) => range.from < range.to);
    if (due) {
      // The knowledge increment is not clipped to the visible window: objects anchored in
      // an older retained range can change state (ray closed, imbalance filled, triangle
      // invalidated) during this interval. The server returns them by their end/active time.
      // Whole chart buckets only, because the server normalizes scopes to them, and always
      // including the bucket still open for the chart timeframe: a 1m-due layer advances every
      // minute on any chart timeframe, and objects born inside the open bucket are returned at
      // once instead of at the next step.
      const from = bucketAt(previousHorizon, this.timeframe);
      const to = shiftBucket(bucketAt(asOf, this.timeframe), this.timeframe, 1);
      const fresh = this.indicatorFreshHorizons.get(key) === asOf ? this.indicatorFresh.get(key) ?? [] : [];
      ranges.push(...missingChartRanges({ from, to }, fresh));
    }
    return mergeChartRanges(ranges);
  }
  private applyBars(incoming: ChartBar[], page: ChartRange, initial: boolean): void {
    const oldDomain = this.domain;
    const wanted = this.target ?? page;
    const minimum = this.timeframe === "1w" ? 345600 : 0;
    const extentFrom = Math.max(minimum, Math.min(oldDomain?.from ?? page.from, page.from, wanted.from));
    const extentTo = Math.max(oldDomain?.to ?? page.to, page.to, wanted.to);
    let keepFrom = extentFrom; let keepTo = extentTo;
    if (bucketDistance(extentFrom, extentTo, this.timeframe) > MAX_CACHED_BUCKETS) {
      const center = shiftBucket(wanted.from, this.timeframe, Math.floor(bucketDistance(wanted.from, wanted.to, this.timeframe) / 2));
      keepFrom = Math.max(extentFrom, Math.max(minimum, shiftBucket(center, this.timeframe, -MAX_CACHED_BUCKETS / 2)));
      keepTo = shiftBucket(keepFrom, this.timeframe, MAX_CACHED_BUCKETS);
      if (keepTo > extentTo) { keepTo = extentTo; keepFrom = Math.max(minimum, shiftBucket(keepTo, this.timeframe, -MAX_CACHED_BUCKETS)); }
    }
    for (const bar of incoming) this.bars.set(bar.openAt, bar);
    for (const time of this.bars.keys()) if (time < keepFrom || time >= keepTo) this.bars.delete(time);
    // Materialize only bounded whitespace over the target, not invented OHLCV. This also
    // establishes the full cold-window time axis before its later pages have arrived.
    const from = Math.max(keepFrom, extentFrom);
    const to = Math.min(keepTo, extentTo);
    this.domain = { from, to };
    for (const [key, ranges] of this.indicatorCoverage) {
      this.indicatorCoverage.set(key, ranges.map((range) => ({ from: Math.max(from, range.from), to: Math.min(to, range.to) })).filter((range) => range.from < range.to));
    }
    for (const [key, ranges] of this.indicatorFresh) {
      this.indicatorFresh.set(key, ranges.map((range) => ({ from: Math.max(from, range.from), to: Math.min(to, range.to) })).filter((range) => range.from < range.to));
    }
    this.covered = this.covered.map((interval) => ({ from: Math.max(from, interval.from), to: Math.min(to, interval.to) })).filter((interval) => interval.from < interval.to);
    this.coverages = this.coverages.filter(({ range }) => range.from >= from && range.to <= to);
    const candleData = []; const volumeData = [];
    const colors = chartColors(this.host);
    // Whitespace, not synthetic OHLCV, preserves actual UTC gaps on the shared time axis.
    for (let time = from, count = 0; time < to && count < MAX_CACHED_BUCKETS; time = shiftBucket(time, this.timeframe, 1), count += 1) {
      const bar = this.displayBar(time);
      const stamp = time as UTCTimestamp;
      candleData.push(bar ? { time: stamp, open: Number(bar.open), high: Number(bar.high), low: Number(bar.low), close: Number(bar.close) } : { time: stamp });
      volumeData.push(bar ? { time: stamp, value: Number(bar.volume), color: Number(bar.close) >= Number(bar.open) ? colors.up : colors.down } : { time: stamp });
    }
    this.applying = true;
    try {
      let precision = 2;
      for (const bars of [this.bars.values(), this.live?.book.values() ?? []]) {
        for (const bar of bars) for (const value of [bar.open, bar.high, bar.low, bar.close]) precision = Math.min(12, Math.max(precision, value.split(".")[1]?.length ?? 0));
      }
      this.precision = precision;
      this.candles.applyOptions({ priceFormat: { type: "price", precision, minMove: 10 ** -precision } });
      this.candles.setData(candleData); this.volumes.setData(volumeData);
      this.indicatorRenderer?.alignDomain();
      if (initial) {
        const last = incoming.at(-1);
        const right = last ? bucketDistance(from, last.openAt, this.timeframe) + 4 : candleData.length - 1;
        this.view = logicalToView({ from: Math.max(0, right - this.screenCapacity + 1), to: right }, from, this.timeframe);
      }
      if (this.view) this.chart.timeScale().setVisibleLogicalRange(viewToLogical(this.view, from, this.timeframe));
      this.restorePrice();
    } finally { this.applying = false; }
  }
  private refreshTheme(): void {
    const colors = chartColors(this.host);
    this.chart.applyOptions({
      layout: { background: { type: ColorType.Solid, color: colors.background }, textColor: colors.text, panes: { separatorColor: colors.grid } },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      rightPriceScale: { borderColor: colors.grid }, timeScale: { borderColor: colors.grid },
      crosshair: { vertLine: { color: colors.text, labelBackgroundColor: colors.grid }, horzLine: { color: colors.text, labelBackgroundColor: colors.grid } },
    });
    this.candles.applyOptions({ upColor: colors.up, downColor: colors.down, borderUpColor: colors.up, borderDownColor: colors.down, wickUpColor: colors.up, wickDownColor: colors.down });
    this.savedPositionRenderer?.setColors({ target: colors.up, stop: colors.down, text: colors.text });
    this.savedCausesRenderer?.setColors({ line: colors.cause });
    // Recolor existing volumes without changing their times, viewport, or fetching any data.
    this.volumes.setData(this.volumes.data().map((point) => {
      const bar = this.displayBar(unixTime(point.time));
      return bar ? { time: point.time, value: Number(bar.volume), color: Number(bar.close) >= Number(bar.open) ? colors.up : colors.down } : point;
    }));
    this.restoreView();
  }
  private refreshTimezone(): void {
    const timezone = effectiveTimezone();
    const weightsChanged = this.calendarAxis.setTimezone(timezone);
    const formatter = (options: Intl.DateTimeFormatOptions) => new Intl.DateTimeFormat("ru-RU", { timeZone: timezone, ...options });
    const year = formatter({ year: "numeric" }); const month = formatter({ month: "short" });
    const day = formatter({ day: "numeric", month: "short" }); const clock = formatter({ hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
    if (weightsChanged) {
      const candleData = [...this.candles.data()]; const volumeData = [...this.volumes.data()];
      this.candles.setData([]); this.volumes.setData([]);
      this.candles.setData(candleData); this.volumes.setData(volumeData);
      this.restoreView();
    }
    this.chart.applyOptions({
      localization: { locale: "ru-RU", timeFormatter: (time: Time) => formatUnix(unixTime(time)) },
      timeScale: { tickMarkFormatter: (time: Time, type: TickMarkType) => {
        const date = new Date(unixTime(time) * 1000);
        return (type === TickMarkType.Year ? year : type === TickMarkType.Month ? month : type === TickMarkType.DayOfMonth ? day : clock).format(date);
      } },
    });
  }
}
