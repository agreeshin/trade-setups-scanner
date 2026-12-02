import { expect, test, type CDPSession, type Page, type Route } from "@playwright/test";
import type { ChartIndicator, IndicatorComputation, IndicatorResult, IndicatorScope } from "../src/lib/chart-indicators";
import type { ChartWorkspace, ChartWorkspaceOperation } from "../src/lib/chart-workspace";
import { chartIndicatorCatalogFixture } from "../test/chart-indicator-fixture";

const MINUTE = 60;
const ANCHOR = 1_796_040_000;
const INITIAL_BUCKETS = 900;
const CACHE_BUCKETS = 10_000;
const colors = ["#00d4ff", "#8b5cf6", "#22c55e", "#f59e0b", "#ec4899"];

const rsi = (index: number): ChartIndicator => ({
  computation: { instanceId: `perf-rsi-${index + 1}`, definitionId: "rsi-wilder", version: 1, params: { length: 10 + index } },
  visible: true,
  presentation: { color: colors[index]!, width: 2, lineStyle: "solid", overbought: 70, oversold: 30 },
});
const pivot: ChartIndicator = {
  computation: { instanceId: "perf-pivot", definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 10, rightMinutes: 10 } },
  visible: true,
  presentation: { color: "#ef4444", width: 1, lineStyle: "solid", overbought: 70, oversold: 30 },
};
const performanceMode = process.env.CHART_PERF_MODE ?? "full";
const rsiIndicators = Array.from({ length: 5 }, (_, index) => rsi(index));
const indicators = performanceMode === "bare" ? [] : performanceMode === "rsi" ? rsiIndicators : performanceMode === "pivot" ? [pivot] : [pivot, ...rsiIndicators];

interface NetworkMetrics {
  requests: number;
  responseBytes: number;
  barRequests: number;
  indicatorRequests: number;
  chartRequests: number;
}
interface MemorySnapshot { heap: number; nodes: number; documents: number; listeners: number }

function indicatorResponse(scope: IndicatorScope, instances: readonly IndicatorComputation[]) {
  const bucketCount = (scope.to - scope.from) / MINUTE;
  const results = instances.map((instance): IndicatorResult => {
    if (instance.definitionId === "pivot-high-ray") {
      const step = Math.max(1, Math.floor(bucketCount / 100));
      return {
        instance, quality: { status: "ready" },
        outputs: [{ name: "rays", quality: { status: "ready" } }, { name: "ray-events", quality: { status: "ready" } }],
        values: [], events: [],
        objects: Array.from({ length: 100 }, (_, index) => {
          const anchorAt = scope.from + Math.min(bucketCount - 1, index * step) * MINUTE;
          return { id: `perf-ray-${index}`, anchorAt, availableAt: anchorAt + MINUTE, price: String(102 + index % 27), endedAt: null, endAvailableAt: null, activeAtFrom: false };
        }),
      };
    }
    return {
      instance, quality: { status: "ready" },
      outputs: [{ name: "rsi", quality: { status: "ready" } }, { name: "divergences", quality: { status: "unavailable", reason: "not_implemented" } }, { name: "bollinger-bands", quality: { status: "unavailable", reason: "not_implemented" } }],
      objects: [], events: [], zones: [],
      values: Array.from({ length: bucketCount }, (_, index) => {
        const openAt = scope.from + index * MINUTE;
        return { openAt, closeAt: openAt + MINUTE, availableAt: openAt + MINUTE, value: String(25 + (index * 7) % 51), quality: { status: "ready" as const } };
      }),
    };
  });
  return { status: "complete" as const, nextCursor: null, scope, instances: results };
}

async function performanceFixture(page: Page) {
  let workspace: ChartWorkspace = {
    revision: 1, selectedInstrumentId: 1, pins: [], indicators, rsiPanelRatio: 0.25,
    views: { 1: { timeframe: "1m", from: ANCHOR - INITIAL_BUCKETS * MINUTE, to: ANCHOR, priceRange: null } },
  };
  const uniqueBars = new Set<number>();
  const network: NetworkMetrics = { requests: 0, responseBytes: 0, barRequests: 0, indicatorRequests: 0, chartRequests: 0 };
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));

  async function json(route: Route, value: unknown, status = 200) {
    const body = JSON.stringify(value);
    network.responseBytes += Buffer.byteLength(body);
    await route.fulfill({ status, contentType: "application/json", body });
  }
  await page.route("**/v1/**", async (route) => {
    network.requests += 1;
    const request = route.request(); const url = new URL(request.url());
    if (url.pathname.startsWith("/v1/chart/")) network.chartRequests += 1;
    if (url.pathname === "/v1/session") return json(route, { expiresAt: Date.now() + 3_600_000 });
    if (url.pathname === "/v1/status") return json(route, { platform: "ready", marketData: "ready" });
    if (url.pathname === "/v1/settings/ui") return json(route, { value: { interface: { timezone: "UTC" } } });
    if (url.pathname === "/v1/instruments") return json(route, { instruments: [{ id: 1, symbol: "BTCUSDT", exchange: "bybit", category: "linear", status: "Trading" }] });
    if (url.pathname === "/v1/chart/indicators") return json(route, chartIndicatorCatalogFixture);
    if (url.pathname === "/v1/chart/workspace") {
      if (request.method() === "PATCH") {
        const body = request.postDataJSON() as { revision: number; operation: ChartWorkspaceOperation };
        if (body.revision !== workspace.revision) return json(route, { error: "chart_workspace_conflict" }, 409);
        const operation = body.operation;
        if (operation.kind === "view") workspace = { ...workspace, views: { ...workspace.views, [operation.instrumentId]: operation.view } };
        if (operation.kind === "select") workspace = { ...workspace, selectedInstrumentId: operation.instrumentId };
        if (operation.kind === "pins") workspace = { ...workspace, pins: operation.pins };
        if (operation.kind === "indicators") workspace = { ...workspace, indicators: operation.indicators };
        if (operation.kind === "rsiPanelRatio") workspace = { ...workspace, rsiPanelRatio: operation.rsiPanelRatio };
        workspace = { ...workspace, revision: workspace.revision + 1 };
      }
      return json(route, workspace);
    }
    if (url.pathname === "/v1/chart/bars") {
      network.barRequests += 1;
      const query = url.searchParams;
      const to = query.has("to") ? Number(query.get("to")) : ANCHOR;
      const from = query.has("from") ? Number(query.get("from")) : to - Number(query.get("limit") ?? 200) * MINUTE;
      const count = (to - from) / MINUTE;
      expect(count).toBeGreaterThan(0); expect(count).toBeLessThanOrEqual(1_000);
      const bars = Array.from({ length: count }, (_, index) => {
        const openAt = from + index * MINUTE; uniqueBars.add(openAt);
        const open = 100 + index % 24; const close = open + (index % 2 ? -1 : 1);
        return { openAt, closeAt: openAt + MINUTE, open: String(open), high: String(open + 3), low: String(open - 3), close: String(close), volume: String(100 + index % 30), turnover: "20000" };
      });
      return json(route, { bars, from, to, latestAnchor: query.has("from") ? null : { closeAt: ANCHOR }, nextCursor: null, coverage: { status: "observed_only" } });
    }
    if (url.pathname === "/v1/chart/indicator-requests") {
      network.indicatorRequests += 1;
      const body = request.postDataJSON() as { scope: IndicatorScope; instances: IndicatorComputation[] };
      expect((body.scope.to - body.scope.from) / MINUTE).toBeLessThanOrEqual(1_000);
      expect(body.instances).toHaveLength(indicators.length);
      return json(route, indicatorResponse(body.scope, body.instances));
    }
    return json(route, {});
  });
  return { network, uniqueBars, errors };
}

const plot = (page: Page) => page.getByRole("img", { name: /Свечи и объёмы/ });
const busy = (page: Page) => plot(page).locator("..");
async function renderedPixels(page: Page) {
  return plot(page).evaluate((host) => [...host.querySelectorAll("canvas")].reduce((sum, canvas) => {
    const data = canvas.getContext("2d")!.getImageData(0, 0, canvas.width, canvas.height).data;
    for (let index = 3; index < data.length; index += 16) if (data[index]! > 0) sum += 1;
    return sum;
  }, 0));
}
async function memorySnapshot(session: CDPSession): Promise<MemorySnapshot> {
  await session.send("HeapProfiler.collectGarbage");
  const performance = await session.send("Performance.getMetrics");
  const dom = await session.send("Memory.getDOMCounters");
  return { heap: performance.metrics.find((metric) => metric.name === "JSHeapUsedSize")?.value ?? 0, nodes: dom.nodes, documents: dom.documents, listeners: dom.jsEventListeners };
}
async function frameSample(page: Page, durationMs: number, action: () => Promise<void>) {
  await page.evaluate(() => {
    const probe = { active: true, last: 0, intervals: [] as number[] };
    (window as unknown as { __chartFrameProbe: typeof probe }).__chartFrameProbe = probe;
    const frame = (now: number) => {
      if (!probe.active) return;
      if (probe.last) probe.intervals.push(now - probe.last);
      probe.last = now; requestAnimationFrame(frame);
    };
    requestAnimationFrame(frame);
  });
  const started = Date.now(); await action();
  if (Date.now() - started < durationMs) await page.waitForTimeout(durationMs - (Date.now() - started));
  return page.evaluate(() => {
    const probe = (window as unknown as { __chartFrameProbe: { active: boolean; intervals: number[] } }).__chartFrameProbe;
    probe.active = false; return probe.intervals;
  });
}
const percentile = (values: number[], fraction: number) => [...values].sort((a, b) => a - b)[Math.max(0, Math.ceil(values.length * fraction) - 1)]!;

test("10k candles, five series and 100 objects stay responsive and bounded", async ({ page }) => {
  const started = Date.now(); const fixture = await performanceFixture(page);
  const cdp = await page.context().newCDPSession(page); await cdp.send("Performance.enable");
  await page.goto("/chart");
  await expect.poll(() => renderedPixels(page)).toBeGreaterThan(1_000);
  const firstDisplayMs = Date.now() - started;
  if (indicators.length) await expect(page.getByLabel("Состояние индикаторов")).toContainText("RSI");

  let preloadDrags = 0;
  while (fixture.uniqueBars.size < CACHE_BUCKETS && preloadDrags < 40) {
    const bounds = (await plot(page).boundingBox())!; const before = fixture.network.barRequests;
    await page.mouse.move(bounds.x + bounds.width * 0.18, bounds.y + bounds.height * 0.35);
    await page.mouse.down(); await page.mouse.move(bounds.x + bounds.width * 0.82, bounds.y + bounds.height * 0.35, { steps: 8 }); await page.mouse.up();
    await expect.poll(() => fixture.network.barRequests).toBeGreaterThan(before);
    await expect(busy(page)).toHaveAttribute("aria-busy", "false");
    preloadDrags += 1;
  }
  expect(fixture.uniqueBars.size).toBeGreaterThanOrEqual(CACHE_BUCKETS);
  const fullCacheMs = Date.now() - started;

  const reverseReads = fixture.network.barRequests;
  for (let index = 0; index < 3; index += 1) {
    const bounds = (await plot(page).boundingBox())!;
    await page.mouse.move(bounds.x + bounds.width * 0.82, bounds.y + bounds.height * 0.35);
    await page.mouse.down(); await page.mouse.move(bounds.x + bounds.width * 0.18, bounds.y + bounds.height * 0.35, { steps: 8 }); await page.mouse.up();
    await page.waitForTimeout(300); await expect(busy(page)).toHaveAttribute("aria-busy", "false");
  }
  expect(fixture.network.barRequests).toBe(reverseReads);
  await page.waitForTimeout(350);

  const requestsBeforeFrames = fixture.network.chartRequests;
  const panFrames = await frameSample(page, 5_000, async () => {
    const bounds = (await plot(page).boundingBox())!; const y = bounds.y + bounds.height * 0.35;
    await page.mouse.move(bounds.x + bounds.width * 0.35, y); await page.mouse.down();
    for (let index = 0; index < 100; index += 1) {
      const phase = index % 40; const fraction = phase <= 20 ? 0.3 + phase / 50 : 0.7 - (phase - 20) / 50;
      await page.mouse.move(bounds.x + bounds.width * fraction, y);
      await page.waitForTimeout(40);
    }
  });
  await page.mouse.up(); await page.waitForTimeout(350);
  const afterPanSettled = fixture.network.chartRequests;
  const zoomFrames = await frameSample(page, 5_000, async () => {
    const bounds = (await plot(page).boundingBox())!; await page.mouse.move(bounds.x + bounds.width * 0.55, bounds.y + bounds.height * 0.35);
    for (let index = 0; index < 100; index += 1) { await page.mouse.wheel(0, index % 2 ? -90 : 90); await page.waitForTimeout(40); }
  });
  expect(fixture.network.chartRequests).toBe(afterPanSettled);
  expect(afterPanSettled - requestsBeforeFrames).toBeLessThanOrEqual(2);
  await page.waitForTimeout(350);

  const frames = [...panFrames, ...zoomFrames]; const p95FrameMs = percentile(frames, 0.95);
  const frameSummary = {
    pan: { frames: panFrames.length, p50: percentile(panFrames, 0.5), p95: percentile(panFrames, 0.95), max: Math.max(...panFrames) },
    zoom: { frames: zoomFrames.length, p50: percentile(zoomFrames, 0.5), p95: percentile(zoomFrames, 0.95), max: Math.max(...zoomFrames) },
  };
  console.log(`CHART_FRAME_SAMPLE ${JSON.stringify(frameSummary)}`);
  expect(frames.length).toBeGreaterThan(300);

  const loaded = await memorySnapshot(cdp); const chartRequestsBeforeHide = fixture.network.chartRequests;
  await page.getByRole("link", { name: "Настройки", exact: true }).click(); await page.waitForTimeout(400);
  expect(fixture.network.chartRequests).toBe(chartRequestsBeforeHide);
  const hidden = await memorySnapshot(cdp);
  for (let index = 0; index < 3; index += 1) {
    await page.getByRole("link", { name: "График", exact: true }).click(); await expect(plot(page)).toBeVisible();
    await page.getByRole("link", { name: "Настройки", exact: true }).click();
  }
  await page.waitForTimeout(400); const reused = await memorySnapshot(cdp);
  expect(reused.heap - hidden.heap).toBeLessThan(12 * 1024 * 1024);
  expect(reused.nodes - hidden.nodes).toBeLessThan(500);
  expect(reused.listeners - hidden.listeners).toBeLessThan(100);

  await page.getByRole("button", { name: "Выйти", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Вход в платформу" })).toBeVisible();
  const disposed = await memorySnapshot(cdp);
  expect(disposed.heap - reused.heap).toBeLessThan(4 * 1024 * 1024);
  expect(disposed.nodes).toBeLessThan(reused.nodes);
  expect(disposed.listeners).toBeLessThan(reused.listeners);
  expect(fixture.errors).toEqual([]);

  console.log(`CHART_PERF ${JSON.stringify({ firstDisplayMs, fullCacheMs, preloadDrags, uniqueBars: fixture.uniqueBars.size, frames: frames.length, p95FrameMs: Number(p95FrameMs.toFixed(2)), maxFrameMs: Number(Math.max(...frames).toFixed(2)), longFrames: frames.filter((value) => value > 50).length, network: fixture.network, memory: { loaded, hidden, reused, disposed } })}`);
  expect(p95FrameMs).toBeLessThanOrEqual(33);
});
