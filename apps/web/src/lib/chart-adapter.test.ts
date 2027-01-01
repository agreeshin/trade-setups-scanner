import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ChartAdapter, type ChartAdapterOptions, type ChartStatus } from "./chart-adapter";
import { MAX_CACHED_BUCKETS, bucketAt, bucketDistance, shiftBucket, type ChartBar, type ChartTimeframe } from "./chart-api";
import { logicalToView, magnifiedView, timeAtLogical, viewToLogical, type ChartView } from "./chart-navigation";
import { chartIndicatorCatalogFixture, chartIndicatorResponseFixture } from "../../test/chart-indicator-fixture";
import { createChartIndicator, imbalanceSegmentKey, parseIndicatorCatalog, type ChartIndicator, type IndicatorComputation, type IndicatorId, type IndicatorResponse, type IndicatorScope } from "./chart-indicators";
import type { ChartLiveCandle, ChartLiveEvent, ChartLiveTransport } from "./chart-live";
import { ChartSavedCausesPrimitive, type ChartSavedCause } from "./chart-saved-causes";
import { applyInterfaceSettings, DEFAULT_INTERFACE_SETTINGS } from "./datetime-format";
import { ChartDrawingsPrimitive } from "./chart-drawings";
import { defaultDrawingStyle, type ChartDrawing } from "./chart-workspace";

const layer = vi.hoisted(() => ({ update: vi.fn<(settings: readonly ChartIndicator[], response: IndicatorResponse | undefined) => void>(), render: vi.fn(), dispose: vi.fn(), finishResize: vi.fn(), hasRsi: false }));
vi.mock("./chart-indicator-renderer", () => ({ ChartIndicatorRenderer: class {
  update(settings: ChartIndicator[], response: IndicatorResponse | undefined) { layer.hasRsi = settings.some((item) => item.visible && item.computation.definitionId === "rsi-wilder"); layer.update(settings, response); }
  renderData() { layer.render(); }
  alignDomain() { /* Domain-only RSI carrier realignment; no indicator data rebuild. */ }
  setRatio() { /* Scheduler mock. */ } tooltip() { return ""; }
  beginResize() { /* Scheduler mock. */ } cancelResize() { /* Scheduler mock. */ }
  finishResize() { layer.finishResize(); }
  region(y: number) { return !layer.hasRsi ? "price" : y >= 295 && y <= 305 ? "resize" : y >= 495 && y <= 505 ? "blocked-resize" : y > 305 && y < 495 ? "rsi" : y > 505 ? "volume" : "price"; }
  dispose() { layer.dispose(); }
} }));

const engine = vi.hoisted(() => {
  interface Range { from: number; to: number }
  interface Point { time: number; value?: number }
  let visible: Range | null = null;
  let listener: ((range: Range | null) => void) | undefined;
  const series = () => {
    let points: Point[] = [];
    let price = { from: 8, to: 14 };
    let autoScale = true;
    const priceScale = {
      applyOptions: vi.fn((options: { autoScale?: boolean }) => { if (options.autoScale !== undefined) autoScale = options.autoScale; }),
      getVisibleRange: () => price,
      setVisibleRange: vi.fn((next: Range) => { autoScale = false; price = { ...next }; }),
      options: () => ({ autoScale }),
    };
    const attachPrimitive = vi.fn((primitive: { attached?: (parameter: { requestUpdate: () => void }) => void }) => primitive.attached?.({ requestUpdate: vi.fn() }));
    const detachPrimitive = vi.fn((primitive: { detached?: () => void }) => primitive.detached?.());
    return { setData: vi.fn((data: Point[]) => { points = data; }), update: vi.fn((point: Point) => { const index = points.findIndex((entry) => entry.time === point.time); if (index >= 0) points[index] = point; else { points.push(point); points.sort((a, b) => a.time - b.time); } }), data: () => points, applyOptions: vi.fn(), priceScale: () => priceScale, priceToCoordinate: (value: number) => value, coordinateToPrice: (value: number) => value,
      attachPrimitive, detachPrimitive, reset: () => { points = []; price = { from: 8, to: 14 }; autoScale = true; attachPrimitive.mockReset(); detachPrimitive.mockReset(); } };
  };
  const candles = series(); const volumes = series();
  let width = 800;
  let sizeListener: (() => void) | undefined;
  const createOptions: { timeScale: { maxBarSpacing?: number } }[] = [];
  const behaviors: unknown[] = [];
  const scale = {
    width: () => width, getVisibleLogicalRange: () => visible, applyOptions: vi.fn(),
    logicalToCoordinate: (logical: number) => visible ? width - 1 - (visible.to - logical + 0.5) * width / (visible.to - visible.from + 1) : null,
    // The real v5.3 API rounds this value; tool clicks must interpolate logicalToCoordinate instead.
    coordinateToLogical: (x: number) => visible ? Math.round(visible.to + 0.5 - (width - 1 - x) * (visible.to - visible.from + 1) / width) : null,
    setVisibleLogicalRange: vi.fn((range: Range) => { visible = range; listener?.(range); }),
    subscribeVisibleLogicalRangeChange: (next: typeof listener) => { listener = next; },
    unsubscribeVisibleLogicalRangeChange: vi.fn(),
    subscribeSizeChange: (next: () => void) => { sizeListener = next; }, unsubscribeSizeChange: vi.fn(),
  };
  const chart = { addSeries: vi.fn(), timeScale: () => scale, applyOptions: vi.fn(), subscribeCrosshairMove: vi.fn(), panes: () => [{ setStretchFactor: vi.fn(), getHeight: () => 540 }, { setStretchFactor: vi.fn(), getHeight: () => 60 }], remove: vi.fn() };
  return { candles, volumes, chart, scale, createOptions, behaviors, resize: (nextWidth: number) => { width = nextWidth; sizeListener?.(); },
    move: (range: Range) => { visible = range; listener?.(range); },
    reset: () => { visible = null; listener = undefined; width = 800; sizeListener = undefined; createOptions.length = 0; behaviors.length = 0; candles.reset(); volumes.reset(); chart.addSeries.mockReset().mockReturnValueOnce(candles).mockReturnValueOnce(volumes); } };
});

describe("live display updates are isolated from saved history and indicators", () => {
  function liveFixture(tf: "1m" | "5m", past = false, latest = 60_000) {
    const sessions: { signal: AbortSignal; receive: (event: ChartLiveEvent) => void }[] = [];
    const transport: ChartLiveTransport = (_context, signal, receive) => new Promise<void>((resolve) => { sessions.push({ signal, receive }); signal.addEventListener("abort", () => resolve(), { once: true }); });
    const from = past ? 6_000 : shiftBucket(60_000, tf, -100); const to = past ? 12_000 : 60_000;
    let savedCloseAt = latest;
    remount({ live: transport, ...(past ? { initialView: { from, to, priceRange: null } } : {}) }, tf);
    vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
      reads.push({ url, ...(init ? { init } : {}) });
      if (init?.method === "POST") { if (typeof init.body !== "string") throw new Error("Expected JSON body"); const body = JSON.parse(init.body) as { scope: IndicatorScope; instances: IndicatorComputation[] }; return Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances)))); }
      const query = new URL(url, "http://localhost").searchParams; const start = query.has("from") ? Number(query.get("from")) : from; const end = query.has("to") ? Number(query.get("to")) : to;
      return Promise.resolve(new Response(JSON.stringify({ bars: [ { ...bar(start), closeAt: shiftBucket(start, tf, 1) } ], from: start, to: end, nextCursor: null, latestAnchor: { closeAt: savedCloseAt } })));
    }));
    const candle = (patch: Partial<ChartLiveCandle> = {}): ChartLiveCandle => ({ ...bar(60_000), closeAt: shiftBucket(60_000, tf, 1), confirmed: false, complete: false, ...patch });
    const send = (value: ChartLiveCandle) => { if (value.confirmed) savedCloseAt = Math.max(savedCloseAt, value.closeAt); sessions.at(-1)!.receive({ kind: "candle", instrumentId: 7, timeframe: tf, candle: value }); };
    const snapshot = () => sessions.at(-1)!.receive({ kind: "snapshot", instrumentId: 7, timeframe: tf, closedThrough: savedCloseAt, candles: [] });
    return { sessions, candle, send, snapshot, saveThrough: (at: number) => { savedCloseAt = at; } };
  }
  it.each(["active", "inactive", "disposed"])("bounds stale history retries when the chart is %s", async (state) => {
    const f = liveFixture("1m");
    adapter.setIndicators([indicatorSetting("rsi-wilder")]);
    await tick(0); f.snapshot(); await tick(300);
    reads.length = 0;
    const candle = f.candle({ confirmed: true, complete: true });
    f.sessions.at(-1)!.receive({ kind: "candle", instrumentId: 7, timeframe: "1m", candle });
    await tick(150);
    const probes = () => reads.filter(({ url }) => new URL(url, "http://localhost").searchParams.get("limit") === "1");
    expect(probes()).toHaveLength(1);
    if (state === "inactive") adapter.setActive(false);
    if (state === "disposed") adapter.dispose();
    if (state !== "active") expect(vi.getTimerCount()).toBe(0);
    await tick(15_000);
    expect(probes()).toHaveLength(state === "active" ? 5 : 1);
    expect(reads.some(({ init }) => init?.method === "POST")).toBe(false);
  });
  it("retries a confirmed minute when saved history catches up without another live event", async () => {
    const f = liveFixture("1m");
    adapter.setIndicators([indicatorSetting("rsi-wilder")]);
    await tick(0); f.snapshot(); await tick(300);
    const closed = f.candle({ confirmed: true, complete: true });
    engine.move(viewToLogical({ from: 59_040, to: closed.closeAt }, engine.candles.data()[0]!.time, "1m"));
    await tick(300);
    reads.length = 0;
    f.sessions.at(-1)!.receive({ kind: "candle", instrumentId: 7, timeframe: "1m", candle: closed });
    await tick(150);
    const probes = () => reads.filter(({ url }) => new URL(url, "http://localhost").searchParams.get("limit") === "1");
    const posts = () => reads.filter(({ init }) => init?.method === "POST");
    expect(probes()).toHaveLength(1);
    expect(posts()).toHaveLength(0);
    f.saveThrough(closed.closeAt);
    await tick(5000);
    expect(probes()).toHaveLength(2);
    expect(posts()).toHaveLength(1);
    expect(JSON.parse(String(posts()[0]!.init?.body)).scope.asOf).toBe(closed.closeAt);
  });
  it.each(["1m", "5m"] as const)("mutates exactly one %s candle/volume, confirms once and creates the next period only from a real event", async (tf) => {
    const f = liveFixture(tf); adapter.setIndicators([indicatorSetting("rsi-wilder")]); await tick(0); f.snapshot();
    const requests = reads.length; const first = f.candle(); f.send(first); f.send(f.candle({ close: "11.501", volume: "11" }));
    expect(engine.candles.data().filter((point) => point.time === 60_000)).toHaveLength(1);
    expect(engine.volumes.data().find((point) => point.time === 60_000)?.value).toBe(11);
    expect(reads).toHaveLength(requests);
    const confirmed = f.candle({ confirmed: true, complete: true, volume: "12" }); f.send(confirmed); await tick(0);
    const afterConfirm = reads.length;
    expect(afterConfirm).toBeGreaterThanOrEqual(requests); expect(afterConfirm).toBeLessThanOrEqual(requests + 2);
    const changes = engine.candles.update.mock.calls.length; f.send(first); f.send(confirmed);
    expect(engine.candles.update).toHaveBeenCalledTimes(changes); expect(engine.volumes.data().find((point) => point.time === 60_000)?.value).toBe(12);
    f.send(f.candle({ openAt: first.closeAt, closeAt: shiftBucket(first.closeAt, tf, 1) }));
    expect(engine.candles.data().filter((point) => point.time === first.closeAt)).toHaveLength(1); await tick(200);
    expect(reads).toHaveLength(afterConfirm);
    expect(layer.update.mock.calls.filter(([, response]) => response).every(([, response]) => response!.scope.asOf >= 60_000 && response!.scope.asOf <= 60_300)).toBe(true);
  });
  it.each(["1m", "5m"] as const)("does not move a past %s viewport or schedule reads during a live/gesture update", async (tf) => {
    const f = liveFixture(tf, true); await tick(0); f.snapshot(); const before = visible(tf); const requests = reads.length;
    f.send(f.candle()); f.send(f.candle({ volume: "11" })); await tick(100);
    expect(visible(tf)).toEqual(before); expect(reads).toHaveLength(requests);
    down(); f.send(f.candle({ volume: "12" })); await tick(500); expect(reads).toHaveLength(requests);
    window.dispatchEvent(new Event("pointercancel")); await tick(0); expect(visible(tf)).toEqual(before);
    adapter.setActive(false); expect(f.sessions[0]!.signal.aborted).toBe(true); const count = reads.length;
    f.send(f.candle({ volume: "999" })); await tick(60_000); expect(reads).toHaveLength(count); expect(f.sessions).toHaveLength(1); expect(vi.getTimerCount()).toBe(0);
    adapter.setActive(true); await tick(0); expect(f.sessions).toHaveLength(2); adapter.dispose(); expect(f.sessions[1]!.signal.aborted).toBe(true); expect(vi.getTimerCount()).toBe(0);
  });
  it("does not rebuild indicators for a provisional update inside the current live candle", async () => {
    const f = liveFixture("5m"); adapter.setIndicators([indicatorSetting("triangles_bullish")]); await tick(0); f.snapshot();
    const before = reads.length; const updates = layer.update.mock.calls.length; const renders = layer.render.mock.calls.length;
    f.send(f.candle({ close: "11.5" })); f.send(f.candle({ close: "11.6" })); await tick(0);
    expect(reads.slice(before).filter((read) => read.init?.method === "POST")).toHaveLength(0);
    expect(layer.update.mock.calls.length).toBe(updates);
    expect(layer.render.mock.calls.length).toBe(renders);
  });
  it("requests only the fresh knowledge increment when a live candle closes", async () => {
    const f = liveFixture("5m"); adapter.setIndicators([indicatorSetting("triangles_bullish")]); await tick(0); f.snapshot();
    const before = reads.length;
    f.send(f.candle({ confirmed: true, complete: true })); await tick(0);
    engine.move(viewToLogical({ from: 59_000, to: 60_300 }, engine.candles.data()[0]!.time, "5m")); await tick(300);
    const posts = reads.slice(before).filter((read) => read.init?.method === "POST");
    // The close itself produces exactly one increment for the due layer: whole chart buckets
    // from the previous horizon through the bucket still open at asOf, never a tail page.
    expect(posts.length).toBeGreaterThanOrEqual(1);
    const increment = JSON.parse(posts[0]!.init!.body as string) as { scope: IndicatorScope; instances: IndicatorComputation[] };
    expect(increment.scope).toEqual({ instrumentId: 7, timeframe: "5m", from: 60_000, to: 60_600, asOf: 60_300 });
    expect(increment.instances.map((instance) => instance.definitionId)).toEqual(["triangles_bullish"]);
    // The pan into uncovered closed history loads coverage only; no page reaches past the closed edge.
    for (const read of posts.slice(1)) {
      const body = JSON.parse(read.init!.body as string) as { scope: IndicatorScope };
      expect(body.scope.to).toBeLessThanOrEqual(bucketAt(body.scope.asOf, "5m"));
      expect(body.scope.to - body.scope.from).toBeLessThanOrEqual(3600);
    }
  });
  it("does not request indicators when a new provisional period opens on a live-following chart", async () => {
    const f = liveFixture("5m"); adapter.setIndicators([indicatorSetting("triangles_bullish"), indicatorSetting("rsi-wilder")]); await tick(0); f.snapshot(); await tick(300);
    const before = reads.length; const updates = layer.update.mock.calls.length; const renders = layer.render.mock.calls.length;
    const next = f.candle({ openAt: 60_300, closeAt: 60_600 });
    f.send(next); f.send({ ...next, close: "11.7" }); await tick(300);
    expect(reads.slice(before).filter((read) => read.init?.method === "POST")).toHaveLength(0);
    expect(layer.update.mock.calls.length).toBe(updates);
    expect(layer.render.mock.calls.length).toBe(renders);
  });
  it("keeps the candle status ready while a live close confirms the horizon and requests the increment", async () => {
    const f = liveFixture("5m"); adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(0); f.snapshot(); await tick(300);
    const before = reports.mock.calls.length;
    f.send(f.candle({ confirmed: true, complete: true })); await tick(0); await tick(300);
    expect(reports.mock.calls.slice(before).map(([status]) => status.kind)).not.toContain("loading");
    expect(reports.mock.calls.at(-1)![0].indicators?.kind).toBe("ready");
    expect(reads.filter((read) => read.init?.method === "POST")).toHaveLength(2);
  });
  it("advances a 1m-due layer every closed minute on a 1h chart, in whole 1h buckets including the open one", async () => {
    const sessions: { signal: AbortSignal; receive: (event: ChartLiveEvent) => void }[] = [];
    const transport: ChartLiveTransport = (_context, signal, receive) => new Promise<void>((resolve) => { sessions.push({ signal, receive }); signal.addEventListener("abort", () => resolve(), { once: true }); });
    remount({ live: transport, initialView: { from: 3_000_000, to: 3_400_000, priceRange: null } }, "1h");
    let savedCloseAt = 3_600_000; const posts: { scope: IndicatorScope; instances: IndicatorComputation[] }[] = [];
    vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
      reads.push({ url, ...(init ? { init } : {}) });
      if (init?.method === "POST") {
        const body = JSON.parse(init.body as string) as { scope: IndicatorScope; instances: IndicatorComputation[] }; posts.push(body);
        return Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances))));
      }
      const query = new URL(url, "http://localhost").searchParams;
      if (query.get("timeframe") === "1m") return Promise.resolve(new Response(JSON.stringify({ bars: [], from: 0, to: 60, nextCursor: null, latestAnchor: { closeAt: savedCloseAt } })));
      const start = query.has("from") ? Number(query.get("from")) : shiftBucket(3_600_000, "1h", -100); const end = query.has("to") ? Number(query.get("to")) : 3_600_000;
      return Promise.resolve(new Response(JSON.stringify({ bars: [{ ...bar(start), closeAt: shiftBucket(start, "1h", 1) }], from: start, to: end, nextCursor: null, latestAnchor: query.has("from") ? null : { closeAt: 3_600_000 } })));
    }));
    const send = (patch: Partial<ChartLiveCandle>) => { const value = { ...bar(3_600_000), closeAt: shiftBucket(3_600_000, "1h", 1), confirmed: false, complete: false, ...patch }; if (value.confirmed) savedCloseAt = Math.max(savedCloseAt, value.closeAt); sessions.at(-1)!.receive({ kind: "candle", instrumentId: 7, timeframe: "1h", candle: value }); };
    adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(0);
    sessions.at(-1)!.receive({ kind: "snapshot", instrumentId: 7, timeframe: "1h", closedThrough: 3_600_000, candles: [] }); await tick(300);
    expect(posts).toHaveLength(1);
    // The past viewport does not grow; only the saved horizon moves, by one minute inside the open hour.
    send({ confirmed: true, complete: true, closeAt: 3_600_060 }); await tick(0); await tick(300);
    expect(posts).toHaveLength(2);
    expect(posts[1]!.scope).toEqual({ instrumentId: 7, timeframe: "1h", from: 3_600_000, to: 3_603_600, asOf: 3_600_060 });
    expect(posts[1]!.instances.map((instance) => instance.definitionId)).toEqual(["pivot-high-ray"]);
    expect(layer.update.mock.calls.at(-1)![1]?.scope.asOf).toBe(3_600_060);
  });
  it("refreshes an older retained range when the knowledge horizon advances", async () => {
    const f = liveFixture("5m", true); adapter.setIndicators([indicatorSetting("triangles_bullish")]); await tick(0); f.snapshot(); await tick(300);
    const before = reads.filter((read) => read.init?.method === "POST").length;
    f.send(f.candle({ confirmed: true, complete: true })); await tick(0);
    const posts = reads.slice(before).filter((read) => read.init?.method === "POST");
    expect(posts.length).toBeGreaterThan(0);
    const body = JSON.parse(posts.at(-1)!.init!.body as string) as { scope: IndicatorScope };
    expect(body.scope.asOf).toBeGreaterThanOrEqual(60_300);
    expect(body.scope.from).toBeLessThanOrEqual(60_000);
    expect(body.scope.to).toBeGreaterThanOrEqual(60_300);
  });
});
vi.mock("lightweight-charts", async (importOriginal) => {
  const actual = await importOriginal<typeof import("lightweight-charts")>();
  return { ...actual, createChartEx: (_host: HTMLElement, behavior: unknown, options: { timeScale: { maxBarSpacing?: number } }) => { engine.createOptions.push(options); engine.behaviors.push(behavior); return engine.chart; } };
});

const bar = (openAt: number): ChartBar => ({ openAt, closeAt: openAt + 60, open: "10.001", high: "12.001", low: "9.001", close: "11.001", volume: "8", turnover: "88" });
const initial = [bar(60_000), bar(60_060), bar(60_180)];
const json = (bars: ChartBar[]) => {
  const query = new URL(reads.at(-1)?.url ?? "/", "http://localhost").searchParams;
  return new Response(JSON.stringify({ bars, from: query.has("from") ? Number(query.get("from")) : 60_000, to: query.has("to") ? Number(query.get("to")) : 60_240, nextCursor: null }));
};
let host: HTMLDivElement;
let adapter: ChartAdapter;
let reads: { url: string; init?: RequestInit }[];
let historical: () => Promise<Response>;
const reports = vi.fn<(status: ChartStatus) => void>();
const tick = (ms: number) => vi.advanceTimersByTimeAsync(ms);
const down = (x = 100, y = 100) => host.dispatchEvent(new MouseEvent("pointerdown", { button: 0, clientX: x, clientY: y, bubbles: true, cancelable: true }));
const pointer = (type: string, pointerId: number, clientX = 100, clientY = 100) => {
  const event = new MouseEvent(type, { button: 0, clientX, clientY, bubbles: true, cancelable: true });
  Object.defineProperty(event, "pointerId", { value: pointerId });
  return event;
};
const wheel = (deltaY = -20, ctrlKey = false, clientX = 100) => host.dispatchEvent(new WheelEvent("wheel", { deltaY, ctrlKey, clientX, cancelable: true }));
const remount = (options: ChartAdapterOptions, timeframe: ChartTimeframe = "1m") => {
  adapter.dispose(); engine.reset(); reads = [];
  const tooltip = document.createElement("div"); adapter = new ChartAdapter(host, tooltip, 7, timeframe, reports, options);
  adapter.setActive(true);
  return tooltip;
};
const visible = (timeframe: ChartTimeframe = "1m") => logicalToView(engine.scale.getVisibleLogicalRange()!, engine.candles.data()[0]!.time, timeframe);
const queryRange = (url: string) => {
  const query = new URL(url, "http://localhost").searchParams;
  return { from: Number(query.get("from")), to: Number(query.get("to")) };
};

beforeEach(() => {
  vi.useFakeTimers(); vi.clearAllMocks(); engine.reset(); reads = []; layer.hasRsi = false;
  historical = () => Promise.resolve(json([]));
  vi.stubGlobal("matchMedia", () => ({ addEventListener: vi.fn(), removeEventListener: vi.fn() }));
  vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
    reads.push({ url, ...(init ? { init } : {}) });
    return url.includes("from=") ? historical() : Promise.resolve(json(initial));
  }));
  host = document.createElement("div"); document.body.append(host);
  adapter = new ChartAdapter(host, document.createElement("div"), 7, "1m", reports);
  adapter.setActive(true);
});
afterEach(() => { adapter.dispose(); host.remove(); applyInterfaceSettings(DEFAULT_INTERFACE_SETTINGS); vi.useRealTimers(); vi.unstubAllGlobals(); });

it("keeps partial saved OHLCV and quality separate from live and empty whitespace", async () => {
  const from = Date.UTC(2024, 1, 1) / 1000; const to = shiftBucket(from, "1M", 2);
  const partial: ChartBar = { ...bar(from), closeAt: shiftBucket(from, "1M", 1), complete: false, quality: { missingMinutes: 3, noTradeMinutes: 2 } };
  historical = () => Promise.resolve(new Response(JSON.stringify({ bars: [partial], from, to, nextCursor: null, coverage: { status: "observed_only", missingMinutes: 3, noTradeMinutes: 2, incompleteBars: 1, unknownRanges: [] } })));
  const tooltip = remount({ initialView: { from, to, priceRange: null }, live: false }, "1M"); await tick(0);
  expect(engine.candles.data().find((point) => point.time === from)).toHaveProperty("open", 10.001);
  expect(engine.candles.data().find((point) => point.time === partial.closeAt)).toEqual({ time: partial.closeAt });
  expect(reports.mock.calls.at(-1)![0].coverage).toMatchObject({ incompleteBars: 1, missingMinutes: 3, noTradeMinutes: 2 });
  const listener = engine.chart.subscribeCrosshairMove.mock.calls.at(-1)?.[0] as ((event: { point: { x: number; y: number }; time: number }) => void) | undefined;
  listener?.({ point: { x: 100, y: 100 }, time: from });
  expect(tooltip.textContent).toContain("отсутствует минут — 3");
});

it("distinguishes saved no-trade and unknown empty coverage", async () => {
  historical = () => Promise.resolve(new Response(JSON.stringify({ bars: [], from: 120_000, to: 120_060, nextCursor: null, coverage: { status: "observed_only", missingMinutes: 0, noTradeMinutes: 1, incompleteBars: 0, unknownRanges: [] } })));
  remount({ initialView: { from: 120_000, to: 120_060, priceRange: null }, exactInitialView: true, live: false }); await tick(0);
  expect(reports.mock.calls.at(-1)![0].emptyReason).toContain("подтверждённое отсутствие торговли");
  expect(engine.candles.data()).toEqual([{ time: 120_000 }]);
  historical = () => Promise.resolve(new Response(JSON.stringify({ bars: [], from: 120_000, to: 120_060, nextCursor: null, coverage: { status: "observed_only", missingMinutes: 0, noTradeMinutes: 0, incompleteBars: 0, unknownRanges: [{ from: 120_000, to: 120_060 }] } })));
  remount({ initialView: { from: 120_000, to: 120_060, priceRange: null }, exactInitialView: true, live: false }); await tick(0);
  expect(reports.mock.calls.at(-1)![0].emptyReason).toContain("нет сохранённого подтверждения");
});

it("keeps a saved-cause tooltip available without a candle timestamp and detaches its primitive", () => {
  const tooltip = remount({ savedCauses: [{ id: "cause", label: "Причина", anchorAt: 60_001, availableAt: 60_061, price: "11.25", indicatorId: "unknown-saved", indicatorVersion: 7, indicatorParams: {}, end: null }] });
  const listener = engine.chart.subscribeCrosshairMove.mock.calls.at(-1)?.[0] as ((event: { point: { x: number; y: number }; hoveredObjectId: string }) => void) | undefined;
  if (!listener) throw new Error("crosshair listener not installed");
  listener({ point: { x: 100, y: 100 }, hoveredObjectId: "saved-cause:cause" });
  expect(tooltip.textContent).toContain("Причина · unknown-saved v7"); expect(tooltip.textContent).toContain("доступна");
  expect(engine.candles.attachPrimitive).toHaveBeenCalledTimes(2); adapter.dispose(); expect(engine.candles.detachPrimitive).toHaveBeenCalledTimes(2);
});

describe("restored UTC windows and stable navigation", () => {
  it("recomputes labels and weights without chart recreation, reads or UTC viewport changes", async () => {
    applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone: "UTC" });
    await tick(0);
    const before = visible(); const beforeTimes = engine.candles.data().map((point) => point.time);
    const behavior = engine.behaviors[0] as { timezone: string; setTimezone: (zone: string) => boolean };
    const readsBefore = reads.length; const removesBefore = engine.chart.remove.mock.calls.length; const writesBefore = engine.candles.setData.mock.calls.length;
    expect(behavior.timezone).toBe("UTC");
    applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone: "Asia/Yekaterinburg" });
    expect(behavior.timezone).toBe("Asia/Yekaterinburg");
    expect(engine.candles.setData).toHaveBeenCalledTimes(writesBefore + 2);
    expect(engine.candles.data().map((point) => point.time)).toEqual(beforeTimes);
    expect(visible()).toEqual(before); expect(reads).toHaveLength(readsBefore); expect(engine.chart.remove).toHaveBeenCalledTimes(removesBefore);
    applyInterfaceSettings({ ...DEFAULT_INTERFACE_SETTINGS, timezone: "Asia/Yekaterinburg" });
    expect(engine.candles.setData).toHaveBeenCalledTimes(writesBefore + 2);
    const options = engine.chart.applyOptions.mock.calls.at(-1)?.[0] as { timeScale: { tickMarkFormatter: (time: number, type: number) => string } };
    expect(typeof options.timeScale.tickMarkFormatter).toBe("function");
    expect(options.timeScale.tickMarkFormatter(60_000, 3)).toBe("21:40");
  });

  it.each(["1m", "5m", "1w", "1M"] as const)("keeps an exact direct one-bucket %s window without padding its read or viewport", async (timeframe) => {
    Object.defineProperty(host, "clientWidth", { configurable: true, value: 1000 });
    const from = timeframe === "1w" ? 345600 : timeframe === "1M" ? Date.UTC(2024, 1, 1) / 1000 : 120_000;
    const to = shiftBucket(from, timeframe, 1);
    historical = () => Promise.resolve(json([{ ...bar(from), closeAt: to }]));
    remount({ initialView: { from, to, priceRange: null }, exactInitialView: true, live: false }, timeframe); await tick(0);
    expect(reads.map((read) => queryRange(read.url))).toEqual([{ from, to }]); expect(visible(timeframe)).toEqual({ from, to });
    expect(engine.createOptions[0]!.timeScale.maxBarSpacing).toBe(1000);
    Object.defineProperty(host, "clientWidth", { configurable: true, value: 1400 }); engine.resize(1400); adapter.setActive(false); adapter.setActive(true); await tick(0);
    expect(engine.scale.applyOptions).toHaveBeenLastCalledWith({ maxBarSpacing: 1400 });
    expect(visible(timeframe)).toEqual({ from, to }); expect(reads).toHaveLength(1);
  });
  it("preserves the default two-bucket navigation minimum without the direct opt-in", async () => {
    remount({ initialView: { from: 120_000, to: 120_060, priceRange: null } }); await tick(0);
    expect(visible()).toEqual({ from: 119_940, to: 120_060 }); expect(reads.map((read) => queryRange(read.url))).toEqual([{ from: 119_940, to: 120_060 }]);
    expect(engine.createOptions[0]!.timeScale.maxBarSpacing).toBeUndefined(); engine.resize(1000); expect(engine.scale.applyOptions).not.toHaveBeenCalled();
  });
  it("rejects passive exact range drift after resize, unlocks real pan/zoom, and preserves the user's resulting view across resize/reactivation", async () => {
    const changed = vi.fn(); remount({ initialView: { from: 120_000, to: 120_060, priceRange: null }, exactInitialView: true, onViewChange: changed }); await tick(0);
    const initial = visible(); engine.resize(1000); engine.move({ from: -1, to: 0 }); await tick(300);
    expect(visible()).toEqual(initial); expect(reads).toHaveLength(1); expect(changed).not.toHaveBeenCalled();
    down(); engine.move({ from: -8, to: -5 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    const panned = visible(); expect(panned).not.toEqual(initial); expect(changed).toHaveBeenCalledOnce(); const readsAfterPan = reads.length;
    engine.resize(600); engine.move({ from: -100, to: 100 }); await tick(300);
    expect(visible()).toEqual(panned); expect(reads).toHaveLength(readsAfterPan); expect(changed).toHaveBeenCalledOnce();
    adapter.setActive(false); engine.move({ from: -200, to: 200 }); adapter.setActive(true); engine.move({ from: -1, to: 0 }); await tick(0);
    expect(visible()).toEqual(panned); expect(reads).toHaveLength(readsAfterPan);
    wheel(80); const zoomed = visible(); expect(zoomed).not.toEqual(panned); await tick(200); const readsAfterZoom = reads.length;
    engine.resize(1200); engine.move({ from: -1, to: 0 }); await tick(300); expect(visible()).toEqual(zoomed); expect(reads).toHaveLength(readsAfterZoom);
    down(); engine.move({ from: 0, to: 2 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0); expect(visible()).not.toEqual(zoomed);
  });
  it("lets a native double-click time reset update the exact context, then protects that new view after resize", async () => {
    remount({ initialView: { from: 120_000, to: 120_060, priceRange: null }, exactInitialView: true }); await tick(0);
    host.dispatchEvent(new MouseEvent("dblclick", { clientX: 100, clientY: 100, bubbles: true })); engine.move({ from: -3, to: 2 }); await tick(200);
    const reset = visible(); expect(reset).not.toEqual({ from: 120_000, to: 120_060 }); const count = reads.length;
    engine.resize(1000); engine.move({ from: -1, to: 0 }); await tick(300); expect(visible()).toEqual(reset); expect(reads).toHaveLength(count);
  });
  it("reports checked target coverage while later cold pages leave the first candles available", async () => {
    let finishSecond!: (response: Response) => void;
    let finishThird!: (response: Response) => void;
    historical = () => reads.length === 1
      ? Promise.resolve(json([bar(120_000)]))
      : reads.length === 2
        ? new Promise<Response>((resolve) => { finishSecond = resolve; })
        : new Promise<Response>((resolve) => { finishThird = resolve; });
    remount({ initialView: { from: 120_000, to: 156_000, priceRange: null }, live: false });
    await tick(0);
    expect(reports.mock.calls.at(-1)![0]).toMatchObject({ kind: "loading", count: 1, history: { loadedBuckets: 200, totalBuckets: 600 } });
    expect(engine.candles.data().find((point) => point.time === 120_000)).toHaveProperty("open");
    finishSecond(json([])); await tick(0);
    expect(reports.mock.calls.at(-1)![0]).toMatchObject({ kind: "loading", count: 1, history: { loadedBuckets: 400, totalBuckets: 600 } });
    finishThird(json([])); await tick(0);
    expect(reports.mock.calls.at(-1)![0]).toMatchObject({ kind: "ready", count: 1 });
    expect(reports.mock.calls.at(-1)![0].history).toBeUndefined();
  });

  it("aggregates saved coverage only after all target pages are fully checked", async () => {
    let finishSecond!: (response: Response) => void;
    let finishThird!: (response: Response) => void;
    const quality = (page: number) => {
      const from = 120_000 + page * 12_000; const to = from + 12_000;
      return Promise.resolve(new Response(JSON.stringify({ bars: [], from, to, nextCursor: null, coverage: { status: "observed_only", missingMinutes: page + 1, noTradeMinutes: 2, incompleteBars: 3, unknownRanges: [{ from, to }] } })));
    };
    historical = () => reads.length === 1 ? quality(0) : reads.length === 2 ? new Promise<Response>((resolve) => { finishSecond = resolve; }) : new Promise<Response>((resolve) => { finishThird = resolve; });
    remount({ initialView: { from: 120_000, to: 156_000, priceRange: null }, live: false }); await tick(0);
    expect(reports.mock.calls.at(-1)![0].coverage).toBeUndefined();
    finishSecond(new Response(JSON.stringify({ bars: [], from: 132_000, to: 144_000, nextCursor: null, coverage: { status: "observed_only", missingMinutes: 2, noTradeMinutes: 2, incompleteBars: 3, unknownRanges: [{ from: 132_000, to: 144_000 }] } }))); await tick(0);
    expect(reports.mock.calls.at(-1)![0].coverage).toBeUndefined();
    finishThird(new Response(JSON.stringify({ bars: [], from: 144_000, to: 156_000, nextCursor: null, coverage: { status: "observed_only", missingMinutes: 3, noTradeMinutes: 2, incompleteBars: 3, unknownRanges: [{ from: 144_000, to: 156_000 }] } }))); await tick(0);
    expect(reports.mock.calls.at(-1)![0].coverage).toEqual({ status: "observed_only", missingMinutes: 6, noTradeMinutes: 6, incompleteBars: 9, unknownRanges: [{ from: 120_000, to: 156_000 }] });
  });

  it("clears historical progress when a later page fails", async () => {
    historical = () => reads.length === 1
      ? Promise.resolve(json([bar(120_000)]))
      : Promise.resolve(new Response(JSON.stringify({ error: "source_unavailable" }), { status: 503 }));
    remount({ initialView: { from: 120_000, to: 156_000, priceRange: null }, live: false });
    await tick(0);
    expect(reports.mock.calls.at(-1)![0]).toMatchObject({ kind: "error", count: 1 });
    expect(reports.mock.calls.at(-1)![0].history).toBeUndefined();
  });

  it("reports only whole nonoverlapping coverage pages belonging to the target", async () => {
    const start = 120_000;
    historical = () => {
      const { from, to } = queryRange(reads.at(-1)!.url);
      return Promise.resolve(new Response(JSON.stringify({ bars: [], from, to, nextCursor: null, coverage: { status: "observed_only", missingMinutes: (to - from) / 60, noTradeMinutes: 0, incompleteBars: 0, unknownRanges: [] } })));
    };
    remount({ initialView: { from: start, to: start + 600 * 60, priceRange: null }, live: false }); await tick(0);
    const move = async (left: number, right: number) => {
      engine.move(viewToLogical({ from: start + left * 60, to: start + right * 60 }, engine.candles.data()[0]!.time, "1m")); await tick(200);
    };
    await move(200, 400);
    expect(reports.mock.calls.at(-1)![0].coverage?.missingMinutes).toBe(200);
    await move(250, 400);
    expect(reports.mock.calls.at(-1)![0].coverage).toBeUndefined();
    expect(reports.mock.calls.at(-1)![0].emptyReason).toBeUndefined();
    await move(10_050, 10_250);
    expect(engine.candles.data()[0]!.time).toBe(start + 250 * 60);
    await move(250, 400);
    expect(reports.mock.calls.at(-1)![0].coverage).toBeUndefined();
    await move(200, 400);
    expect(reports.mock.calls.at(-1)![0].coverage).toBeUndefined();
  });

  it("fills the whole cold restored window in bounded pages without a latest read or anchor jump", async () => {
    const view: ChartView = { from: 120_000, to: 120_000 + 615 * 60, priceRange: { min: 4, max: 16 } };
    const changed = vi.fn();
    remount({ initialView: view, onViewChange: changed });
    await tick(0);
    expect(reads).toHaveLength(4);
    expect(reads.every((read) => read.url.includes("from="))).toBe(true);
    expect(reads.map((read) => bucketDistance(queryRange(read.url).from, queryRange(read.url).to, "1m"))).toEqual([200, 200, 200, 15]);
    expect(visible()).toEqual({ from: view.from, to: view.to });
    expect(engine.candles.data()).toHaveLength(615);
    expect(engine.candles.data().every((point) => Object.keys(point).length === 1)).toBe(true);
    expect(engine.candles.priceScale().getVisibleRange()).toEqual({ from: 4, to: 16 });
    expect(changed).not.toHaveBeenCalled();
    engine.move(engine.scale.getVisibleLogicalRange()!); await tick(300);
    expect(reads).toHaveLength(4);
  });

  it("pages calendar months without treating them as fixed thirty-day periods", async () => {
    const from = Date.UTC(2015, 0, 1) / 1000; const to = shiftBucket(from, "1M", 125);
    remount({ initialView: { from, to, priceRange: null } }, "1M");
    await tick(0);
    expect(reads.map((read) => queryRange(read.url))).toEqual([
      { from, to: shiftBucket(from, "1M", 50) },
      { from: shiftBucket(from, "1M", 50), to: shiftBucket(from, "1M", 100) },
      { from: shiftBucket(from, "1M", 100), to },
    ]);
    expect(visible("1M")).toEqual({ from, to });
  });

  it("keeps the fractional UTC viewport when left pages are inserted", async () => {
    await tick(0);
    down(); engine.move({ from: -250.375, to: -20.125 });
    const before = visible();
    await tick(500); expect(reads).toHaveLength(1);
    window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(reads).toHaveLength(3);
    expect(visible()).toEqual(before);
    const after = engine.scale.getVisibleLogicalRange()!;
    expect(after.from % 1).toBeCloseTo(0.625); expect(after.to % 1).toBeCloseTo(0.875);
    engine.move(after); await tick(300); expect(reads).toHaveLength(3);
  });

  it("does not continue an in-flight cold fill while the pointer is down", async () => {
    let finish: ((response: Response) => void) | undefined;
    historical = () => new Promise<Response>((resolve) => { finish = resolve; });
    remount({ initialView: { from: 120_000, to: 156_000, priceRange: null } });
    await tick(0); expect(reads).toHaveLength(1);
    down();
    historical = () => Promise.resolve(json([]));
    finish!(json([])); await tick(500); expect(reads).toHaveLength(1);
    window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(reads).toHaveLength(3);
  });

  it("zooms immediately around the right visible boundary without Ctrl and commits a wheel burst once", async () => {
    const changed = vi.fn();
    remount({ onViewChange: changed }); await tick(0); changed.mockClear();
    const before = engine.scale.getVisibleLogicalRange()!;
    const price = engine.candles.priceScale().getVisibleRange();
    wheel(-30, false, 50); wheel(-30, false, 600);
    const after = engine.scale.getVisibleLogicalRange()!;
    expect(after.to).toBeCloseTo(before.to, 10);
    expect(after.to - after.from).toBeLessThan(before.to - before.from);
    expect(engine.candles.priceScale().getVisibleRange()).toEqual(price);
    expect(changed).not.toHaveBeenCalled(); expect(reads).toHaveLength(1);
    await tick(199); expect(changed).not.toHaveBeenCalled();
    await tick(1); expect(changed).toHaveBeenCalledTimes(1);
  });

  it("retains the exact fractional coordinate under Ctrl+wheel, not the nearest candle", async () => {
    await tick(0);
    const range = engine.scale.getVisibleLogicalRange()!;
    const x = 277.25;
    const x0 = engine.scale.logicalToCoordinate(0)!; const x1 = engine.scale.logicalToCoordinate(1)!;
    const anchor = (x - x0) / (x1 - x0);
    expect(Math.abs(anchor - Math.round(anchor))).toBeGreaterThan(0.01);
    wheel(-80, true, x); wheel(30, true, x); wheel(-50, true, x);
    expect(engine.scale.logicalToCoordinate(anchor)).toBeCloseTo(x, 8);
    expect(engine.scale.getVisibleLogicalRange()?.to).not.toBeCloseTo(range.to);
    await tick(200);
    // A prepend changes logical indices, never the UTC time or screen position of the anchor.
    expect(visible().to).toBeGreaterThan(visible().from);
  });

  it("centers manual Y around the starting visible center, saves only on release, and never fetches for Y", async () => {
    const changed = vi.fn<(view: ChartView) => void>(); remount({ onViewChange: changed }); await tick(0); changed.mockClear();
    down(820, 40);
    window.dispatchEvent(new MouseEvent("pointermove", { clientY: 160, cancelable: true }));
    const range = engine.candles.priceScale().getVisibleRange();
    expect((range.from + range.to) / 2).toBeCloseTo(11);
    expect(range.to - range.from).toBeGreaterThan(6);
    await tick(500); expect(reads).toHaveLength(1); expect(changed).not.toHaveBeenCalled();
    window.dispatchEvent(new MouseEvent("pointerup")); await tick(300);
    expect(changed).toHaveBeenCalledTimes(1);
    expect(changed.mock.calls[0]![0].priceRange).toEqual({ min: range.from, max: range.to });
    expect(reads).toHaveLength(1);
    adapter.resetPriceScale(); expect(changed.mock.calls.at(-1)![0].priceRange).toBeNull();
    expect(engine.candles.priceScale().options().autoScale).toBe(true);
    expect(reads).toHaveLength(1);
  });

  it("retains manual Y across data insertion, theme, resize, and hidden-route reactivation without latest spins", async () => {
    const saved: ChartView = { from: 120_000, to: 132_000, priceRange: { min: 4.25, max: 18.5 } };
    remount({ initialView: saved }); await tick(0);
    engine.move({ from: -25.5, to: 150.75 }); await tick(200);
    const before = visible(); const count = reads.length;
    document.documentElement.dataset.theme = "dark"; await tick(0);
    engine.resize(450); await tick(300);
    expect(visible()).toEqual(before);
    expect(engine.candles.priceScale().getVisibleRange()).toEqual({ from: 4.25, to: 18.5 });
    expect(reads).toHaveLength(count);
    down(); engine.move({ from: -300, to: -200 }); adapter.setActive(false);
    document.documentElement.dataset.theme = "light"; engine.resize(600); await tick(300);
    adapter.setActive(true); await tick(0);
    expect(visible()).toEqual(before); expect(reads).toHaveLength(count);
    expect(reads.every((read) => read.url.includes("from="))).toBe(true);
  });

  it("restores a cancelled Y gesture and allows the next horizontal gesture to load", async () => {
    await tick(0); down(820, 100);
    window.dispatchEvent(new MouseEvent("pointermove", { clientY: 300, cancelable: true }));
    window.dispatchEvent(new Event("pointercancel")); await tick(0);
    expect(engine.candles.priceScale().options().autoScale).toBe(true);
    expect(reads).toHaveLength(1);
    down(); engine.move({ from: -25, to: -5 });
    window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(reads).toHaveLength(2);
  });

  it("bounds retained series and coverage, and reloads evicted history without duplicate candles", async () => {
    const start = 120_000;
    historical = () => {
      const range = queryRange(reads.at(-1)!.url);
      return Promise.resolve(json(Array.from({ length: (range.to - range.from) / 60 }, (_, index) => bar(range.from + index * 60))));
    };
    remount({ initialView: { from: start, to: start + 2_000 * 60, priceRange: null } }); await tick(0);
    for (const offset of [2_000, 4_000, 6_000, 8_000]) {
      engine.move(viewToLogical({ from: start + offset * 60, to: start + (offset + 2_000) * 60 }, engine.candles.data()[0]!.time, "1m"));
      await tick(200);
      expect(engine.candles.data().length).toBeLessThanOrEqual(MAX_CACHED_BUCKETS);
      expect(new Set(engine.candles.data().map((point) => point.time)).size).toBe(engine.candles.data().length);
    }
    expect(engine.candles.data()).toHaveLength(MAX_CACHED_BUCKETS);
    expect(engine.candles.data().every((point) => "open" in point)).toBe(true);
    expect(engine.candles.data().some((point) => point.time === start)).toBe(true);

    engine.move(viewToLogical({ from: start + 10_000 * 60, to: start + 12_000 * 60 }, engine.candles.data()[0]!.time, "1m"));
    await tick(200);
    expect(engine.candles.data()).toHaveLength(MAX_CACHED_BUCKETS);
    expect(engine.candles.data().some((point) => point.time === start)).toBe(false);
    const count = reads.length;
    engine.move(viewToLogical({ from: start, to: start + 2_000 * 60 }, engine.candles.data()[0]!.time, "1m")); await tick(200);
    expect(reads.length).toBeGreaterThan(count);
    expect(engine.candles.data().some((point) => point.time === start)).toBe(true);
    expect(engine.candles.data()).toHaveLength(MAX_CACHED_BUCKETS);
    expect(new Set(engine.candles.data().map((point) => point.time)).size).toBe(MAX_CACHED_BUCKETS);
    expect(visible()).toEqual({ from: start, to: start + 2_000 * 60 });
  });
});

describe("pointer capture ownership and outside release", () => {
  it("leaves field capture to the native engine and waits for the matching outside release", async () => {
    await tick(0);
    const capture = vi.fn(); const release = vi.fn();
    Object.assign(host, { setPointerCapture: capture, hasPointerCapture: () => false, releasePointerCapture: release });
    host.dispatchEvent(pointer("pointerdown", 7));
    expect(capture).not.toHaveBeenCalled();
    engine.move({ from: -20, to: -1 });
    window.dispatchEvent(pointer("pointerup", 8)); await tick(300);
    expect(reads).toHaveLength(1);
    window.dispatchEvent(pointer("pointerup", 7)); await tick(0);
    expect(reads).toHaveLength(2);
    await tick(500); expect(reads).toHaveLength(2);
    expect(release).not.toHaveBeenCalled();
  });

  it("does not let post-release capture loss erase the committed missing-window plan", async () => {
    await tick(0);
    host.dispatchEvent(pointer("pointerdown", 7));
    engine.move({ from: -20, to: -1 });
    window.dispatchEvent(pointer("pointerup", 7));
    host.dispatchEvent(pointer("lostpointercapture", 7));
    await tick(0); expect(reads).toHaveLength(2);
    await tick(500); expect(reads).toHaveLength(2);
  });

  it("keeps capture for manual Y, cancels active capture loss, and releases on completion", async () => {
    const changed = vi.fn<(view: ChartView) => void>(); remount({ onViewChange: changed }); await tick(0); changed.mockClear();
    const captured = new Set<number>();
    const capture = vi.fn((id: number) => { captured.add(id); });
    const release = vi.fn((id: number) => { captured.delete(id); host.dispatchEvent(pointer("lostpointercapture", id)); });
    Object.assign(host, { setPointerCapture: capture, hasPointerCapture: (id: number) => captured.has(id), releasePointerCapture: release });
    host.dispatchEvent(pointer("pointerdown", 7, 820, 100));
    expect(capture).toHaveBeenCalledWith(7);
    window.dispatchEvent(pointer("pointermove", 7, 1000, 200));
    captured.delete(7); host.dispatchEvent(pointer("lostpointercapture", 7)); await tick(0);
    expect(engine.candles.priceScale().options().autoScale).toBe(true);
    expect(changed).not.toHaveBeenCalled(); expect(reads).toHaveLength(1);
    host.dispatchEvent(pointer("pointerdown", 8, 820, 100));
    window.dispatchEvent(pointer("pointermove", 8, 1000, 220));
    window.dispatchEvent(pointer("pointerup", 8, 1000, 220)); await tick(300);
    expect(release).toHaveBeenCalledWith(8); expect(captured.size).toBe(0);
    expect(changed).toHaveBeenCalledTimes(1); expect(reads).toHaveLength(1);
    expect(engine.candles.priceScale().options().autoScale).toBe(false);
  });
});

describe("one-shot drawing and zoom tools", () => {
  it("keeps a half-candle click as fractional UTC instead of snapping coordinateToLogical", async () => {
    remount({ initialView: { from: 60_000, to: 60_600, priceRange: null }, live: false }, "5m"); await tick(0);
    const x0 = engine.scale.logicalToCoordinate(0)!; const x1 = engine.scale.logicalToCoordinate(1)!; const x = (x0 + x1) / 2;
    const logical = (x - x0) / (x1 - x0); const expected = Math.round(timeAtLogical(logical, engine.candles.data()[0]!.time, "5m"));
    const zoom = vi.fn(); adapter.setTools("zoom", [], zoom, vi.fn(), vi.fn()); host.dispatchEvent(pointer("pointerdown", 7, x, 100));
    expect(expected).toBe(60_150); expect(zoom.mock.calls[0]![0]).toBe(expected);
  });

  it("uses symmetric main-price margins without changing the volume scale", () => {
    expect(engine.candles.priceScale().applyOptions).toHaveBeenCalledWith({ scaleMargins: { top: 0.15, bottom: 0.15 } });
    expect(engine.volumes.priceScale().applyOptions).toHaveBeenCalledWith({ scaleMargins: { top: 0.05, bottom: 0 }, autoScale: true });
  });

  it("reports an integer UTC/price click and the actual auto-price viewport for zoom", async () => {
    await tick(0); const zoom = vi.fn(); const done = vi.fn();
    adapter.setTools("zoom", [], zoom, vi.fn(), done);
    host.dispatchEvent(pointer("pointerdown", 7, 200, 100));
    expect(zoom).toHaveBeenCalledOnce();
    expect(zoom.mock.calls[0]![0]).toEqual(expect.any(Number)); expect(Number.isSafeInteger(zoom.mock.calls[0]![0])).toBe(true);
    expect(zoom.mock.calls[0]![1]).toBe(100);
    expect(zoom.mock.calls[0]![2]).toMatchObject({ priceRange: { min: 8, max: 14 } });
    expect(done).toHaveBeenCalledOnce(); expect(reads).toHaveLength(1);
  });

  it("keeps the first anchor across callback rerenders, previews and commits inherited style once", async () => {
    await tick(0); const saved = vi.fn<(drawings: ChartDrawing[]) => void>(); const done = vi.fn();
    const selected = vi.fn(); const defaults = { trend: { ...defaultDrawingStyle("trend"), color: "#123456", width: 4 as const, lineStyle: "dashed" as const } };
    adapter.setTools("trend", [], vi.fn(), saved, done, defaults, null, selected);
    host.dispatchEvent(pointer("pointerdown", 7, 100, 25));
    const primitive = engine.candles.attachPrimitive.mock.calls.map(([value]) => value).find((value) => value instanceof ChartDrawingsPrimitive);
    if (!(primitive instanceof ChartDrawingsPrimitive)) throw new Error("drawings primitive not attached");
    const state = primitive as unknown as { draft: ChartDrawing | undefined };
    expect(state.draft?.points[0]?.price).toBe(25);
    // The page effect refreshes all callbacks after every workspace render.
    adapter.setTools("trend", [], vi.fn(), saved, done, defaults, null, selected);
    host.dispatchEvent(pointer("pointermove", 7, 300, 40)); expect(state.draft?.points[1]?.price).toBe(40);
    host.dispatchEvent(pointer("pointerdown", 7, 300, 40));
    expect(saved).toHaveBeenCalledOnce(); expect(saved.mock.calls[0]![0]).toHaveLength(1);
    expect(saved.mock.calls[0]![0][0]).toMatchObject({ kind: "trend", color: "#123456", width: 4, lineStyle: "dashed", stopColor: "#ef5350", targetColor: "#26a69a", points: [{ price: 25 }, { price: 40 }] });
    expect(saved.mock.calls[0]![0][0]!.points.every((point) => Number.isSafeInteger(point.time))).toBe(true);
    expect(selected).toHaveBeenCalledWith(saved.mock.calls[0]![0][0]!.id); expect(state.draft).toBeUndefined(); expect(done).toHaveBeenCalledOnce(); expect(reads).toHaveLength(1);
  });

  it("creates both one-point tools and erases only the hit figure", async () => {
    await tick(0); const saved = vi.fn<(drawings: ChartDrawing[]) => void>(); const done = vi.fn();
    adapter.setTools("horizontal", [], vi.fn(), saved, done); host.dispatchEvent(pointer("pointerdown", 7, 200, 50));
    const level = saved.mock.calls[0]![0][0]!; expect(level).toMatchObject({ kind: "horizontal", color: "#2962ff", points: [{ price: 50 }] }); expect(level.points).toHaveLength(1);
    saved.mockClear(); adapter.setTools("horizontalRay", [level], vi.fn(), saved, done); host.dispatchEvent(pointer("pointerdown", 8, 300, 75));
    const right = saved.mock.calls[0]![0][1]!; expect(right).toMatchObject({ kind: "horizontalRay", points: [{ price: 75 }] }); expect(right.points).toHaveLength(1);
    saved.mockClear(); done.mockClear();
    adapter.setTools("erase", [level, right], vi.fn(), saved, done); host.dispatchEvent(pointer("pointerdown", 9, 200, 50));
    expect(saved).toHaveBeenCalledWith([right]); expect(done).toHaveBeenCalledOnce();
    saved.mockClear(); done.mockClear(); host.dispatchEvent(pointer("pointerdown", 9, 200, 120));
    expect(saved).not.toHaveBeenCalled(); expect(done).not.toHaveBeenCalled();
  });

  it("normalizes two-click long and short positions even when price and time move opposite", async () => {
    await tick(0); const saved = vi.fn<(drawings: ChartDrawing[]) => void>();
    adapter.setTools("shortPosition", [], vi.fn(), saved, vi.fn()); host.dispatchEvent(pointer("pointerdown", 1, 300, 50)); host.dispatchEvent(pointer("pointerdown", 2, 100, 70));
    const short = saved.mock.calls[0]![0][0]!; expect(short.points).toHaveLength(3);
    expect(short.points[1]!.time).toBeGreaterThan(short.points[0]!.time); expect(short.points[1]!.price).toBeLessThan(short.points[0]!.price); expect(short.points[2]!.price).toBeGreaterThan(short.points[0]!.price); expect(short.points[2]!.time).toBe(short.points[0]!.time);
    saved.mockClear(); adapter.setTools("longPosition", [], vi.fn(), saved, vi.fn()); host.dispatchEvent(pointer("pointerdown", 3, 300, 50)); host.dispatchEvent(pointer("pointerdown", 4, 100, 30));
    const long = saved.mock.calls[0]![0][0]!; expect(long.points[1]!.time).toBeGreaterThan(long.points[0]!.time); expect(long.points[1]!.price).toBeGreaterThan(long.points[0]!.price); expect(long.points[2]!.price).toBeLessThan(long.points[0]!.price);
  });

  it("selects a body without starting pan and persists only a completed selected-handle drag", async () => {
    await tick(0); const saved = vi.fn<(drawings: ChartDrawing[]) => void>();
    adapter.setTools("trend", [], vi.fn(), saved, vi.fn()); host.dispatchEvent(pointer("pointerdown", 1, 100, 25)); host.dispatchEvent(pointer("pointerdown", 2, 300, 45));
    const trend = saved.mock.calls[0]![0][0]!; const selected = vi.fn(); saved.mockClear();
    adapter.setTools("cursor", [trend], vi.fn(), saved, vi.fn(), {}, null, selected);
    expect(host.dispatchEvent(pointer("pointerdown", 3, 200, 35))).toBe(false); expect(selected).toHaveBeenCalledWith(trend.id);
    window.dispatchEvent(pointer("pointerup", 3)); expect(saved).not.toHaveBeenCalled();
    adapter.setTools("cursor", [trend], vi.fn(), saved, vi.fn(), {}, trend.id, selected);
    host.dispatchEvent(pointer("pointerdown", 4, 100, 25)); window.dispatchEvent(pointer("pointermove", 4, 150, 30)); expect(saved).not.toHaveBeenCalled();
    window.dispatchEvent(pointer("pointerup", 4, 150, 30)); expect(saved).toHaveBeenCalledOnce(); expect(saved.mock.calls[0]![0][0]!.points[0]!.price).toBe(30);
    const empty = host.dispatchEvent(pointer("pointerdown", 5, 700, 300)); expect(empty).toBe(true); expect(selected).toHaveBeenLastCalledWith(null);
  });

  it("keeps position target and stop independent and on their valid sides while dragging", async () => {
    await tick(0); const style = defaultDrawingStyle("longPosition");
    const position: ChartDrawing = { id: "position", kind: "longPosition", points: [{ time: 60_000, price: 50 }, { time: 60_300, price: 70 }, { time: 60_000, price: 40 }], ...style };
    const saved = vi.fn<(drawings: ChartDrawing[]) => void>(); adapter.setTools("cursor", [position], vi.fn(), saved, vi.fn(), {}, position.id);
    const primitive = engine.candles.attachPrimitive.mock.calls.map(([value]) => value).find((value) => value instanceof ChartDrawingsPrimitive) as ChartDrawingsPrimitive;
    const geometry = (primitive as unknown as { coordinates: () => { points: { x: number; y: number }[] }[] }).coordinates()[0]!.points;
    host.dispatchEvent(pointer("pointerdown", 1, geometry[1]!.x, geometry[1]!.y)); window.dispatchEvent(pointer("pointermove", 1, geometry[1]!.x + 20, 20)); window.dispatchEvent(pointer("pointerup", 1));
    const moved = saved.mock.calls[0]![0][0]!; expect(moved.points[1]!.price).toBeGreaterThan(moved.points[0]!.price); expect(moved.points[2]).toEqual(position.points[2]);
  });

  it("cancels an unfinished anchor only when the tool actually changes", async () => {
    await tick(0); const saved = vi.fn();
    adapter.setTools("dateRange", [], vi.fn(), saved, vi.fn()); host.dispatchEvent(pointer("pointerdown", 7, 100, 25));
    adapter.setTools("cursor", [], vi.fn(), saved, vi.fn()); adapter.setTools("dateRange", [], vi.fn(), saved, vi.fn());
    host.dispatchEvent(pointer("pointerdown", 8, 300, 40)); expect(saved).not.toHaveBeenCalled();
  });
});

describe("bounded chart adapter scheduling", () => {
  it("loads authenticated latest once and inserts real whitespace, not fake candles", async () => {
    await tick(0);
    expect(reads).toHaveLength(1); expect(reads[0]!.url).toBe("/v1/chart/bars?instrumentId=7&timeframe=1m&limit=133");
    expect(reads[0]!.init?.credentials).toBe("same-origin");
    expect(new Headers(reads[0]!.init?.headers).get("x-platform-request")).toBe("1");
    expect(engine.candles.data()).toHaveLength(4); expect(engine.candles.data()[2]).toEqual({ time: 60_120 });
    expect(engine.volumes.data()[0]).toMatchObject({ time: 60_000, value: 8 });
  });

  it("does not read during drag, plans once on release, and reuses a checked window", async () => {
    await tick(0); down(); engine.move({ from: -20, to: -1 });
    await tick(500); expect(reads).toHaveLength(1);
    window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(reads).toHaveLength(2); expect(engine.scale.getVisibleLogicalRange()).toEqual({ from: 0, to: 19 });
    engine.move({ from: 0, to: 19 }); await tick(200); expect(reads).toHaveLength(2);
  });

  it("debounces a wheel burst and cancels it on pointer cancellation or hiding", async () => {
    await tick(0); engine.move({ from: -10, to: -1 });
    wheel(); await tick(150);
    wheel(); await tick(199); expect(reads).toHaveLength(1);
    await tick(1); expect(reads).toHaveLength(2);
    down(); engine.move({ from: -40, to: -20 }); window.dispatchEvent(new Event("pointercancel"));
    await tick(500); expect(reads).toHaveLength(2);
    engine.move({ from: -40, to: -20 }); adapter.setActive(false);
    await tick(500); expect(reads).toHaveLength(2);
  });

  it("does not start the next in-flight historical page during a wheel debounce", async () => {
    await tick(0);
    let finish: ((response: Response) => void) | undefined;
    historical = () => new Promise<Response>((resolve) => { finish = resolve; });
    engine.move({ from: -600, to: -1 }); await tick(200);
    expect(reads).toHaveLength(2);
    // A range page resolves while the user has already started another wheel burst.
    wheel();
    finish!(json([])); await tick(0);
    expect(reads).toHaveLength(2);
    await tick(199); expect(reads).toHaveLength(2);
    await tick(1); expect(reads).toHaveLength(3);
  });

  it("uses declared coverage including trailing empty buckets and anchors the actual last bar", async () => {
    vi.stubGlobal("fetch", vi.fn((url: string) => {
      reads.push({ url });
      return Promise.resolve(new Response(JSON.stringify({ bars: initial, from: 60_000, to: 60_600, nextCursor: null })));
    }));
    await tick(0);
    expect(engine.candles.data()).toHaveLength(10);
    expect(engine.scale.getVisibleLogicalRange()?.to).toBe(7);
    engine.move({ from: 0, to: 9 }); await tick(200);
    expect(reads).toHaveLength(1);
  });

  it("clamps navigation before Unix epoch without issuing an invalid negative window", async () => {
    await tick(0); engine.move({ from: -1200, to: -900 }); await tick(200);
    for (const read of reads.filter((entry) => entry.url.includes("from="))) expect(Number(new URL(read.url, "http://localhost").searchParams.get("from"))).toBeGreaterThanOrEqual(0);
  });

  it("does not schedule series reads for the price scale and releases requests/timers on dispose", async () => {
    await tick(0); down(820); window.dispatchEvent(new MouseEvent("pointerup")); await tick(300);
    expect(reads).toHaveLength(1);
    engine.move({ from: -500, to: -1 }); adapter.dispose(); await tick(500);
    expect(reads).toHaveLength(1); expect(engine.chart.remove).toHaveBeenCalled(); expect(vi.getTimerCount()).toBe(0);
  });
});

const indicatorSetting = (id: IndicatorId) => createChartIndicator(parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find((item) => item.id === id)!, `${id}-instance`);
function indicatorTransport(post?: (body: { scope: IndicatorScope; instances: IndicatorComputation[] }, init: RequestInit) => Promise<Response>, latest?: (init: RequestInit) => Promise<Response>) {
  const requests: { scope: IndicatorScope; instances: IndicatorComputation[] }[] = [];
  vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
    reads.push({ url, ...(init ? { init } : {}) });
    const query = new URL(url, "http://localhost").searchParams;
    if (init?.method === "POST") {
      if (typeof init.body !== "string") throw new Error("Expected JSON body");
      const body = JSON.parse(init.body) as { scope: IndicatorScope; instances: IndicatorComputation[] }; requests.push(body);
      return post ? post(body, init) : Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances))));
    }
    if (query.get("limit") === "1") return latest ? latest(init!) : Promise.resolve(new Response(JSON.stringify({ bars: [bar(60_540)], from: 60_540, to: 60_600, latestAnchor: { closeAt: 60_600 }, nextCursor: null })));
    if (query.has("from")) return Promise.resolve(json(initial.filter((item) => item.openAt >= Number(query.get("from")) && item.openAt < Number(query.get("to")))));
    return Promise.resolve(new Response(JSON.stringify({ bars: initial, from: 60_000, to: 60_240, latestAnchor: { closeAt: 60_600 }, nextCursor: null })));
  }));
  return requests;
}
describe("indicators share the committed navigation plan but not candle failures", () => {
  it("loads a layer once when settings arrive just before candle history resolves", async () => {
    let finish!: (response: Response) => void;
    historical = () => new Promise<Response>((resolve) => { finish = resolve; });
    remount({ initialView: { from: 60_000, to: 60_240, priceRange: null } });
    await tick(0);
    const requests = indicatorTransport(async (body) => {
      await new Promise((resolve) => setTimeout(resolve, 50));
      return new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances)));
    });
    adapter.setIndicators([indicatorSetting("rsi-wilder")]);
    finish(json(initial));
    await tick(100);
    expect(requests).toHaveLength(1);
    expect(layer.update.mock.calls.some(([, response]) => response?.instances.length === 1)).toBe(true);
  });
  it("retries a changed candle page and metadata anchor without exposing a manual retry", async () => {
    let attempts = 0;
    const conflict = () => Promise.resolve(new Response(JSON.stringify({ error: "chart_source_changed" }), { status: 409 }));
    historical = () => attempts++ ? Promise.resolve(json(initial)) : conflict();
    const initialView = { from: 60_000, to: 60_240, priceRange: null };
    remount({ initialView }); await tick(300); expect(attempts).toBe(2);
    let anchors = 0;
    const requests = indicatorTransport(undefined, () => anchors++ ? Promise.resolve(new Response(JSON.stringify({ bars: [], from: 60_540, to: 60_600, latestAnchor: { closeAt: 60_600 } }))) : conflict());
    adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(300);
    expect(anchors).toBe(2); expect(requests).toHaveLength(1);
    expect(reports.mock.calls.some(([s]) => s.kind === "error" || s.indicators?.kind === "error")).toBe(false);
  });
  it("caps a wide hourly magnifier at one screen, preserves both anchors and loads only the uncovered edge", async () => {
    engine.resize(360);
    const time = 3_600_023;
    const view = magnifiedView({ from: 0, to: 7_200_000, priceRange: { min: 20, max: 40 } }, "1h", "1m", time, 55, adapter.screenCapacity)!;
    expect(view.to - view.from).toBe(60 * 60);
    expect((view.from + view.to - 60) / 2).toBe(time);
    remount({ initialView: view }); await tick(1000);
    expect(engine.candles.priceScale().getVisibleRange()).toEqual({ from: 45, to: 65 });
    expect(reads).toHaveLength(1);
    const first = queryRange(reads[0]!.url);
    expect(first.to - first.from).toBe(61 * 60);
    engine.move({ from: 5, to: 65 }); await tick(1000);
    expect(reads.map((read) => queryRange(read.url))).toEqual([first, { from: first.to, to: first.to + 300 }]);
  });
  it("bounds both RSI horizons to the visible close, but keeps full raw history for geometry", async () => {
    const requests = indicatorTransport((body) => {
      if (body.instances[0]!.definitionId.startsWith("rsi") && body.scope.asOf > 60_240) return Promise.resolve(new Response(JSON.stringify({ error: "indicator_resource_limit" }), { status: 422 }));
      return Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances))));
    });
    remount({ initialView: { from: 60_000, to: 60_240, priceRange: null } });
    adapter.setIndicators([indicatorSetting("rsi-wilder"), indicatorSetting("rsi-divergence"), indicatorSetting("pivot-high-ray"), indicatorSetting("imbalance")]); await tick(0);
    expect(Object.fromEntries(requests.map(({ instances, scope }) => [instances[0]!.definitionId, scope.asOf]))).toEqual({ "rsi-wilder": 60_240, "rsi-divergence": 60_240, "pivot-high-ray": 60_600, imbalance: 60_600 });
    expect(reports.mock.calls.at(-1)![0].indicators?.kind).toBe("ready");
  });
  it("publishes a fast layer while a slow one is pending and retries only a changed source", async () => {
    let finish!: (response: Response) => void; let attempts = 0;
    const requests = indicatorTransport((body) => {
      if (body.instances[0]!.definitionId === "pivot-high-ray" && !attempts++) return new Promise((resolve) => { finish = resolve; });
      return Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances))));
    });
    adapter.setIndicators([indicatorSetting("pivot-high-ray"), indicatorSetting("rsi-wilder")]); await tick(0);
    expect(layer.update.mock.calls.at(-1)![1]!.instances.map((v) => v.instance.definitionId)).toEqual(["rsi-wilder"]);
    finish(new Response(JSON.stringify({ error: "chart_source_changed" }), { status: 409 })); await tick(299);
    expect(requests).toHaveLength(2); await tick(1);
    expect(requests).toHaveLength(3); expect(requests[2]!.instances[0]!.definitionId).toBe("pivot-high-ray");
    expect(layer.update.mock.calls.at(-1)![1]!.instances).toHaveLength(2);
    expect(reports.mock.calls.some(([s]) => s.indicators?.kind === "error")).toBe(false);
  });
  it("keeps the loaded page visible when a later page reports a changed source, then replaces the whole affected window", async () => {
    let calls = 0;
    const requests = indicatorTransport((body) => {
      const response = chartIndicatorResponseFixture(body.scope, body.instances);
      response.instances[0]!.sourceManifestId = ++calls === 1 ? "old" : "new";
      return Promise.resolve(new Response(JSON.stringify(response)));
    });
    remount({ initialView: { from: 60_000, to: 126_000, priceRange: null } });
    adapter.setIndicators([indicatorSetting("imbalance")]); await tick(0);
    expect(layer.update.mock.calls.at(-1)![1]!.instances).toHaveLength(1);
    expect(layer.update.mock.calls.at(-1)![1]!.instances[0]!.sourceManifestId).toBe("old");
    await tick(300); expect(requests).toHaveLength(4);
    expect(requests[2]!.scope).toEqual(requests[0]!.scope);
    expect(layer.update.mock.calls.at(-1)![1]!.instances[0]!.sourceManifestId).toBe("new");
    expect(layer.update.mock.calls.at(-1)![1]!.instances[0]!.imbalanceSegments!.length).toBeGreaterThan(0);
  });
  it("caps history retries and cancels pending backoff on hide", async () => {
    const requests = indicatorTransport(() => Promise.resolve(new Response(JSON.stringify({ error: "chart_source_changed" }), { status: 409 })));
    adapter.setIndicators([indicatorSetting("imbalance")]); await tick(10_000);
    expect(requests).toHaveLength(4); expect(reports.mock.calls.some(([s]) => s.indicators?.kind === "error")).toBe(false);
    adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(0); adapter.setActive(false); await tick(5000);
    expect(requests).toHaveLength(5); expect(vi.getTimerCount()).toBe(0);
  });
  it("retries a busy request pool with backoff and keeps the retained layer", async () => {
    let busy = 0;
    const requests = indicatorTransport((body) => busy++ < 1
      ? Promise.resolve(new Response(JSON.stringify({ error: "chart_busy" }), { status: 429 }))
      : Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances)))));
    adapter.setIndicators([indicatorSetting("imbalance")]); await tick(200);
    expect(requests).toHaveLength(1); expect(reports.mock.calls.some(([s]) => s.indicators?.kind === "error")).toBe(false);
    await tick(3000);
    expect(requests).toHaveLength(2); expect(reports.mock.calls.at(-1)![0].indicators?.kind).toBe("ready");
    expect(layer.update.mock.calls.at(-1)![1]?.instances[0]!.imbalanceSegments!.length).toBeGreaterThan(0);
    expect(vi.getTimerCount()).toBe(0);
  });
  it("reports a busy request pool as an error only after the bounded retries", async () => {
    const requests = indicatorTransport(() => Promise.resolve(new Response(JSON.stringify({ error: "chart_busy" }), { status: 429 })));
    adapter.setIndicators([indicatorSetting("imbalance")]); await tick(10_000);
    expect(requests).toHaveLength(4);
    expect(reports.mock.calls.at(-1)![0].indicators?.kind).toBe("error");
    expect(reports.mock.calls.at(-1)![0].indicators?.error).toContain("HTTP 429");
    expect(vi.getTimerCount()).toBe(0);
  });
  it("merges imbalance fragments across pages without overwriting shared zone IDs or repeating computation for presentation-only changes", async () => {
    const requests = indicatorTransport((body) => {
      const response = chartIndicatorResponseFixture(body.scope, body.instances);
      const original = { id: "same-zone", timeframe: "1h" as const, direction: "bearish" as const, originalLower: "100", originalUpper: "120", startAt: 59_940 };
      response.instances[0]!.imbalanceSegments = [{ ...original, lower: "110", upper: "120", endAt: null }, { ...original, lower: "100", upper: "105", endAt: null },
        ...(body.scope.from === 60_000 ? [{ ...original, lower: "105", upper: "110", endAt: 60_060 }] : [])];
      return Promise.resolve(new Response(JSON.stringify(response)));
    });
    remount({ initialView: { from: 60_000, to: 60_000 + 1100 * 60, priceRange: null } });
    const setting = indicatorSetting("imbalance"); adapter.setIndicators([setting]); await tick(0);
    expect(requests).toHaveLength(2); expect(requests.every((request) => request.instances[0]!.definitionId === "imbalance")).toBe(true);
    const fragments = layer.update.mock.calls.at(-1)![1]!.instances[0]!.imbalanceSegments!;
    expect(fragments).toHaveLength(3); expect(new Set(fragments.map(imbalanceSegmentKey)).size).toBe(3);
    expect(fragments.map((fragment) => fragment.lower).sort()).toEqual(["100", "105", "110"]);
    const styled = structuredClone(setting); styled.presentation.imbalanceStyles!.bearishFilled.fillColor = "#abc";
    adapter.setIndicators([styled]); await tick(100); expect(requests).toHaveLength(2);
    adapter.setIndicators([{ ...styled, visible: false }]); await tick(100); expect(requests).toHaveLength(2);
    expect(reports.mock.calls.at(-1)![0].kind).toBe("ready");
  });
  it("updates immutable cause presentation from personal settings without recreating primitives or requesting an extra cause computation", async () => {
    const requests = indicatorTransport(); const setting = indicatorSetting("pivot-high-ray"); const hidden = { ...indicatorSetting("rsi-wilder"), visible: false };
    const cause: ChartSavedCause = { id: "saved-highlight", label: "Сохранённый факт", anchorAt: 60_001, availableAt: 60_061, price: "011.2500", indicatorId: "pivot-high-ray", indicatorVersion: 1, indicatorParams: setting.computation.params, end: { at: 60_030, price: "011.7500" } };
    const bytes = JSON.stringify(cause); const tooltip = remount({ live: false, initialView: { from: 60_000, to: 60_240, priceRange: null }, exactInitialView: true, savedCauses: [cause] });
    const primitive = engine.candles.attachPrimitive.mock.calls.map(([value]) => value).find((value) => value instanceof ChartSavedCausesPrimitive); if (!(primitive instanceof ChartSavedCausesPrimitive)) throw new Error("saved cause primitive not attached"); const setPresentation = vi.spyOn(primitive, "setIndicators");
    expect(primitive.describe("saved-cause:saved-highlight")).toContain("нейтральное оформление"); adapter.setIndicators([setting, hidden]); await tick(0);
    expect(setPresentation).toHaveBeenLastCalledWith([setting, hidden]); expect(primitive.describe("saved-cause:saved-highlight")).toContain("текущий пользовательский слой (точное совпадение)");
    expect(requests).toHaveLength(1); expect(requests[0]!.instances).toEqual([setting.computation]); expect(requests[0]!.scope).toMatchObject({ instrumentId: 7, timeframe: "1m", from: 60_000, to: 60_240 });
    const styled: ChartIndicator = { ...setting, presentation: { ...setting.presentation, color: "#AbC", width: 5, lineStyle: "dotted" } };
    adapter.setIndicators([styled, hidden]); await tick(100); expect(setPresentation).toHaveBeenLastCalledWith([styled, hidden]); expect(requests).toHaveLength(1); expect(engine.createOptions).toHaveLength(1); expect(engine.candles.attachPrimitive).toHaveBeenCalledTimes(2); expect(JSON.stringify(cause)).toBe(bytes);
    const listener = engine.chart.subscribeCrosshairMove.mock.calls.at(-1)?.[0] as (event: { point: { x: number; y: number }; hoveredObjectId: string }) => void;
    listener({ point: { x: 100, y: 100 }, hoveredObjectId: "saved-cause:saved-highlight" }); expect(tooltip.textContent).toContain("011.2500"); expect(tooltip.textContent).toContain("сохранённый факт"); expect(tooltip.textContent).toContain("текущий пользовательский слой");
    adapter.setIndicators([{ ...styled, visible: false }, hidden]); await tick(0); expect(primitive.describe("saved-cause:saved-highlight")).toContain("нейтральное оформление");
    adapter.dispose(); expect(engine.candles.detachPrimitive).toHaveBeenCalledTimes(2); expect(primitive.describe("saved-cause:saved-highlight")).toBe("");
    expect((adapter as unknown as { options: Record<string, unknown> }).options).not.toHaveProperty("savedCauses"); expect((adapter as unknown as { options: Record<string, unknown> }).options).not.toHaveProperty("savedPosition");
    const state = primitive as unknown as { causes: ChartSavedCause[]; presentations: Map<string, unknown>; geometry: unknown }; expect(state.causes).toEqual([]); expect(state.presentations.size).toBe(0); expect(state.geometry).toBeUndefined(); expect(vi.getTimerCount()).toBe(0);
  });
  it("uses one metadata-only saved raw anchor for a cold historical viewport and admits late confirmations", async () => {
    const requests = indicatorTransport((body) => {
      const response = chartIndicatorResponseFixture(body.scope, body.instances);
      response.instances[0]!.objects = [{ id: "late", anchorAt: 60_060, availableAt: 60_300, price: "115.12345678", endedAt: null, endAvailableAt: null, activeAtFrom: false }];
      return Promise.resolve(new Response(JSON.stringify(response)));
    });
    const saved = { from: 60_000, to: 60_240, priceRange: null };
    remount({ initialView: saved }); adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(0);
    expect(requests).toHaveLength(1); expect(requests[0]!.scope).toEqual({ instrumentId: 7, timeframe: "1m", from: saved.from, to: saved.to, asOf: 60_600 });
    expect(reads.filter((entry) => entry.url.includes("limit=1"))).toHaveLength(1); expect(visible()).toEqual({ from: saved.from, to: saved.to });
    expect(engine.candles.data().some((point) => point.time === 60_540)).toBe(false);
    expect(layer.update.mock.calls.some(([, response]) => response?.instances[0]?.objects[0]?.id === "late")).toBe(true);
    adapter.setActive(false); adapter.setActive(true); await tick(0); expect(requests).toHaveLength(1); expect(reads.filter((entry) => entry.url.includes("limit=1"))).toHaveLength(1);
  });
  it("aborts historical anchor discovery on keep-alive hide and ignores its stale horizon", async () => {
    let finish: ((response: Response) => void) | undefined; let firstSignal: AbortSignal | undefined; let latestReads = 0;
    const metadata = (at: number) => new Response(JSON.stringify({ bars: [], from: at - 60, to: at, nextCursor: null, latestAnchor: { closeAt: at } }));
    const requests = indicatorTransport(undefined, (init) => {
      latestReads += 1;
      if (latestReads === 1) { firstSignal = init.signal!; return new Promise((resolve) => { finish = resolve; }); }
      return Promise.resolve(metadata(60_720));
    });
    remount({ initialView: { from: 60_000, to: 60_240, priceRange: null } }); adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(0);
    expect(latestReads).toBe(1); adapter.setActive(false); expect(firstSignal!.aborted).toBe(true);
    finish!(metadata(60_600)); await tick(0); expect(requests).toHaveLength(0);
    adapter.setActive(true); await tick(0); expect(latestReads).toBe(2); expect(requests[0]!.scope.asOf).toBe(60_720);
  });
  it("does not refetch for styling, hiding/showing, price/RSI divider or RSI-axis reset", async () => {
    const requests = indicatorTransport(); const changed = vi.fn(); remount({ onViewChange: changed });
    const setting = indicatorSetting("rsi-wilder"); adapter.setIndicators([setting]); await tick(0); changed.mockClear();
    const count = reads.length;
    const styled = { ...setting, presentation: { ...setting.presentation, color: "#123456", width: 5 } };
    adapter.setIndicators([styled]); await tick(500); expect(requests).toHaveLength(1);
    down(100, 300); await tick(500); window.dispatchEvent(new MouseEvent("pointerup")); await tick(500);
    expect(layer.finishResize).toHaveBeenCalledTimes(1); expect(changed).not.toHaveBeenCalled(); expect(reads).toHaveLength(count);
    const price = engine.candles.priceScale().getVisibleRange(); host.dispatchEvent(new MouseEvent("dblclick", { clientX: 820, clientY: 400, bubbles: true, cancelable: true }));
    expect(engine.candles.priceScale().getVisibleRange()).toEqual(price); expect(changed).not.toHaveBeenCalled();
    adapter.setIndicators([{ ...styled, visible: false }]); await tick(0); adapter.setIndicators([styled]); await tick(0); expect(requests).toHaveLength(1);
  });
  it("aborts a superseded computation and never applies its late response", async () => {
    let finish: ((response: Response) => void) | undefined; let firstBody: { scope: IndicatorScope; instances: IndicatorComputation[] } | undefined; let firstSignal: AbortSignal | undefined;
    const requests = indicatorTransport((body, init) => {
      if (!firstBody) { firstBody = body; firstSignal = init.signal!; return new Promise((resolve) => { finish = resolve; }); }
      return Promise.resolve(new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances))));
    });
    const first = indicatorSetting("rsi-wilder"); adapter.setIndicators([first]); await tick(0); expect(requests).toHaveLength(1);
    const next: ChartIndicator = { ...first, computation: { instanceId: first.computation.instanceId, definitionId: "rsi-wilder", version: 1, params: { length: 15 } } };
    adapter.setIndicators([next]); expect(firstSignal!.aborted).toBe(true); await tick(0);
    finish!(new Response(JSON.stringify(chartIndicatorResponseFixture(firstBody!.scope, firstBody!.instances)))); await tick(0);
    expect(requests).toHaveLength(2); expect(requests[1]!.instances[0]!.params).toEqual({ length: 15 });
    const applied = layer.update.mock.calls.map(([, response]) => response).filter(Boolean);
    expect(applied).not.toHaveLength(0); expect(applied.every((response) => { const instance = response!.instances[0]!.instance; return instance.definitionId === "rsi-wilder" && instance.params.length === 15; })).toBe(true);
    adapter.setActive(false); adapter.dispose(); expect(layer.dispose).toHaveBeenCalled(); expect(vi.getTimerCount()).toBe(0);
  });
  it("keeps candle navigation alive after indicator failure and pages wide indicator windows", async () => {
    indicatorTransport(() => Promise.resolve(new Response(JSON.stringify({ error: "indicator_resource_limit" }), { status: 422 })));
    adapter.setIndicators([indicatorSetting("pivot-high-ray")]); await tick(0);
    expect(reports.mock.calls.at(-1)![0]).toMatchObject({ kind: "ready", indicators: { kind: "error" } });
    const count = reads.length; down(); engine.move({ from: -20, to: -1 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(reads.length).toBeGreaterThan(count); expect(reports.mock.calls.at(-1)![0].kind).toBe("ready");
    const requests = indicatorTransport(); remount({ initialView: { from: 60_000, to: 60_000 + 1100 * 60, priceRange: null } }); adapter.setIndicators([indicatorSetting("rsi-wilder")]); await tick(0);
    expect(requests).toHaveLength(2); expect(reports.mock.calls.at(-1)![0]).toMatchObject({ kind: "ready", indicators: { kind: "ready" } });
  });
  it("retains RSI during navigation and an independent pivot failure", async () => {
    const requests = indicatorTransport((body) => Promise.resolve(body.instances.some((item) => item.definitionId === "pivot-high-ray")
      ? new Response(JSON.stringify({ error: "indicator_resource_limit" }), { status: 422 })
      : new Response(JSON.stringify(chartIndicatorResponseFixture(body.scope, body.instances)))));
    remount({ initialView: { from: 60_000, to: 60_240, priceRange: null } });
    adapter.setIndicators([indicatorSetting("pivot-high-ray"), indicatorSetting("rsi-wilder")]); await tick(0);
    expect(requests).toHaveLength(2);
    expect(layer.update.mock.calls.at(-1)![1]?.instances.some((entry) => entry.instance.definitionId === "rsi-wilder" && entry.values.length > 0)).toBe(true);
    down(); engine.move({ from: -2, to: 1 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(requests.filter((request) => request.instances[0]?.definitionId === "rsi-wilder").at(-1)?.scope.to).toBe(60_000);
    expect(layer.update.mock.calls.at(-1)![1]?.instances.some((entry) => entry.instance.definitionId === "rsi-wilder" && entry.values.length >= 4)).toBe(true);
  });
  it.each([["15m", 900, "triangles"], ["1h", 3600, "triangles"], ["15m", 900, "triangles_bullish"], ["1h", 3600, "triangles_bearish"]] as const)("keeps 15m triangles and their markers when panning %s by %i across pages for %s", async (tf, step, id) => {
    const from = 36_000;
    const setting = indicatorSetting(id);
    if (setting.computation.definitionId !== id) throw new Error("Expected triangles");
    setting.computation.params.timeframes = ["15m"];
    const requests = indicatorTransport(({ scope, instances }) => {
      const response = chartIndicatorResponseFixture(scope, instances);
      const result = response.instances[0]!;
      const figure = result.triangles![0]!;
      const crossing = { ...figure, id: "crossing", startAt: from - 900, endAt: from + 900, availableAt: from + 300, pole: null,
        touches: figure.touches.map((touch) => ({ ...touch, at: from - 900 + touch.at - scope.from })) };
      result.triangles = scope.from < from - 2 * step ? [] : [crossing, { ...figure, id: `triangle-${scope.from}` }];
      return Promise.resolve(new Response(JSON.stringify(response)));
    });
    remount({ initialView: { from, to: from + 4 * step, priceRange: null } }, tf);
    adapter.setIndicators([setting]); await tick(0);
    const ids = () => layer.update.mock.calls.at(-1)![1]?.instances[0]?.triangles?.map((t) => t.id).sort();
    const pan = async (left: number) => {
      down(); engine.move({ from: left, to: left + 3 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    };
    expect(ids()).toEqual(["crossing", `triangle-${from}`]);
    await pan(-2);
    const merged = ["crossing", `triangle-${from - 2 * step}`, `triangle-${from}`];
    expect(ids()).toEqual(merged);
    await pan(-2); // Empty page before the two figures.
    expect(ids()).toEqual(merged);
    await pan(4);
    expect(requests).toHaveLength(3);
    expect(ids()).toEqual(merged);
  });
  it("merges RSI-divergence zones across paged indicator windows", async () => {
    const requests = indicatorTransport(); remount({ initialView: { from: 60_000, to: 60_000 + 1100 * 60, priceRange: null } });
    adapter.setIndicators([indicatorSetting("rsi-divergence")]); await tick(0);
    expect(requests).toHaveLength(2);
    const responses = layer.update.mock.calls.map(([, response]) => response).filter(Boolean);
    const zones = responses.at(-1)!.instances[0]!.zones!.map((zone) => zone.id);
    expect(zones).toContain("saved-zone-1");
    expect(zones).toContain("saved-zone-2");
    down(); engine.move({ from: -20, to: -1 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    expect(requests.filter((request) => request.instances[0]?.definitionId === "rsi-divergence").at(-1)?.scope.to).toBeLessThan(60_000 + 1000 * 60);
    expect(layer.update.mock.calls.at(-1)![1]?.instances[0]!.zones!.length).toBeGreaterThanOrEqual(2);
  });
  it("does not request or rebuild indicators when panning and zooming inside loaded candles", async () => {
    const requests = indicatorTransport();
    remount({ initialView: { from: 60_000, to: 60_600, priceRange: null }, live: false });
    adapter.setIndicators([indicatorSetting("triangles_bullish")]); await tick(0);
    expect(requests.length).toBeGreaterThan(0);
    const count = requests.length; const updates = layer.update.mock.calls.length; const renders = layer.render.mock.calls.length;
    down(); engine.move({ from: 2, to: 5 }); window.dispatchEvent(new MouseEvent("pointerup")); await tick(0);
    wheel(-20); await tick(300);
    expect(requests).toHaveLength(count);
    expect(layer.update.mock.calls.length).toBe(updates);
    expect(layer.render.mock.calls.length).toBe(renders);
  });
});
