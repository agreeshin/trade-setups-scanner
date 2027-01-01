import { expect, test, type Page } from "@playwright/test";
import { readFileSync } from "node:fs";
import type { ChartWorkspace, ChartWorkspaceOperation } from "../src/lib/chart-workspace";
import { chartIndicatorCatalogFixture, chartIndicatorResponseFixture, geometryCatalog } from "../test/chart-indicator-fixture";
import type { ChartIndicator, IndicatorComputation, IndicatorScope } from "../src/lib/chart-indicators";
import type { ChartLiveCandle } from "../src/lib/chart-live";
import { chartSetupContextFixture } from "../test/chart-setup-context-fixture";
import type { SavedJson } from "../src/lib/chart-setup-context";

const periods: Record<string, number> = { "1m": 60, "2m": 120, "5m": 300, "10m": 600, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400, "1w": 604800 };
const latestAnchor = (tf: string) => tf === "1M" ? Date.UTC(2026, 10, 1) / 1000 : tf === "1w" ? Date.UTC(2026, 10, 30) / 1000 : Math.floor(1_796_040_000 / periods[tf]!) * periods[tf]!;
const distance = (from: number, to: number, tf: string) => {
  if (tf !== "1M") return (to - from) / periods[tf]!;
  const a = new Date(from * 1000); const b = new Date(to * 1000);
  return (b.getUTCFullYear() - a.getUTCFullYear()) * 12 + b.getUTCMonth() - a.getUTCMonth();
};
const shift = (at: number, tf: string, count: number) => {
  if (tf !== "1M") return at + periods[tf]! * count;
  const date = new Date(at * 1000);
  return Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + count, 1) / 1000;
};
async function chartFixture(page: Page, initial?: ChartWorkspace, prepareIndicators?: (response: ReturnType<typeof chartIndicatorResponseFixture>) => void, completeTail = false) {
  let workspace: ChartWorkspace = initial ?? { revision: 0, selectedInstrumentId: 1, pins: [], views: {}, indicators: [], rsiPanelRatio: 0.25 };
  const writes: { revision: number; operation: ChartWorkspaceOperation }[] = [];
  let failNextWrite = false;
  let conflictNextWrite = false;
  let conflictWorkspace: ChartWorkspace | undefined;
  let nextWriteGate: Promise<void> | undefined;
  let workspaceReadFailure = false; const workspaceReadRevisions: number[] = [];
  const reads: { query: URLSearchParams; at: number; authenticated: boolean }[] = [];
  const indicatorRequests: { scope: IndicatorScope; instances: IndicatorComputation[]; authenticated: boolean }[] = [];
  let indicatorFailure = false;
  // The saved 1m horizon only advances when a test explicitly confirms it; live events alone never do.
  let savedCloseAt = 0;
  const errors: string[] = []; const apiRequests: { path: string; method: string; authenticated: boolean }[] = [];
  page.on("request", (request) => { const url = new URL(request.url()); if (url.pathname.startsWith("/v1/")) apiRequests.push({ path: url.pathname, method: request.method(), authenticated: request.headers()["x-platform-request"] === "1" }); });
  page.on("pageerror", (error) => errors.push(error.message));
  await page.emulateMedia({ colorScheme: "dark" });
  await page.route("**/v1/**", async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname === "/v1/session") return route.fulfill({ json: { expiresAt: Date.now() + 3600000 } });
    if (url.pathname === "/v1/status") return route.fulfill({ json: { platform: "ready", marketData: "ready" } });
    if (url.pathname === "/v1/settings/ui") return route.fulfill({ json: { value: { interface: { timezone: "Europe/Berlin" } } } });
    if (url.pathname === "/v1/chart/indicators") return route.fulfill({ json: chartIndicatorCatalogFixture });
    if (url.pathname === "/v1/chart/indicator-requests") {
      const body = route.request().postDataJSON() as { scope: IndicatorScope; instances: IndicatorComputation[] };
      indicatorRequests.push({ ...body, authenticated: route.request().headers()["x-platform-request"] === "1" });
      const response = chartIndicatorResponseFixture(body.scope, body.instances); prepareIndicators?.(response);
      return indicatorFailure ? route.fulfill({ status: 422, json: { error: "indicator_resource_limit" } }) : route.fulfill({ json: response });
    }
    if (url.pathname === "/v1/chart/workspace") {
      if (route.request().method() === "GET") {
        workspaceReadRevisions.push(workspace.revision);
        if (workspaceReadFailure) return route.fulfill({ status: 503, json: { error: "fixture_workspace_unavailable" } });
      }
      if (route.request().method() === "PATCH") {
        const body = route.request().postDataJSON() as { revision: number; operation: ChartWorkspaceOperation };
        writes.push(body);
        const gate = nextWriteGate; nextWriteGate = undefined;
        if (gate) await gate;
        if (failNextWrite) { failNextWrite = false; return route.fulfill({ status: 503, json: {} }); }
        if (conflictNextWrite) { conflictNextWrite = false; workspace = conflictWorkspace ?? { ...workspace, revision: workspace.revision + 4, selectedInstrumentId: 2 }; conflictWorkspace = undefined; return route.fulfill({ status: 409, json: { error: "chart_workspace_conflict" } }); }
        if (body.revision !== workspace.revision) return route.fulfill({ status: 409, json: { error: "chart_workspace_conflict" } });
        const operation = body.operation;
        if (operation.kind === "select") workspace = { ...workspace, selectedInstrumentId: operation.instrumentId };
        if (operation.kind === "zoomTimeframe") workspace = { ...workspace, zoomTimeframe: operation.zoomTimeframe };
        if (operation.kind === "drawings") {
          const drawingsByInstrument = { ...workspace.drawingsByInstrument };
          if (operation.drawings.length) drawingsByInstrument[operation.instrumentId] = operation.drawings;
          else delete drawingsByInstrument[operation.instrumentId];
          workspace = { ...workspace, drawingsByInstrument, drawingDefaults: { ...workspace.drawingDefaults, ...operation.defaults } };
        }
        if (operation.kind === "pins") workspace = { ...workspace, pins: operation.pins };
        if (operation.kind === "view") workspace = { ...workspace, views: { ...workspace.views, [operation.instrumentId]: operation.view } };
        if (operation.kind === "acceptView") workspace = { ...workspace, selectedInstrumentId: operation.instrumentId, views: { ...workspace.views, [operation.instrumentId]: operation.view } };
        if (operation.kind === "indicators") workspace = { ...workspace, indicators: operation.indicators };
        if (operation.kind === "rsiPanelRatio") workspace = { ...workspace, rsiPanelRatio: operation.rsiPanelRatio };
        workspace = { ...workspace, revision: workspace.revision + 1 };
      }
      return route.fulfill({ json: workspace });
    }
    if (url.pathname === "/v1/instruments") return route.fulfill({ json: { instruments: [
      { id: 1, symbol: "BTCUSDT", exchange: "bybit", category: "linear", status: "Trading" },
      { id: 2, symbol: "ETHUSDT", exchange: "other", category: "linear", status: "Trading" },
    ] } });
    if (url.pathname === "/v1/chart/bars") {
      const query = url.searchParams;
      reads.push({ query, at: Date.now(), authenticated: route.request().headers()["x-platform-request"] === "1" });
      const tf = query.get("timeframe")!;
      const anchor = latestAnchor(tf);
      const to = query.has("to") ? Number(query.get("to")) : anchor;
      const from = query.has("from") ? Number(query.get("from")) : shift(to, tf, query.has("limit") ? -Number(query.get("limit")) : tf === "1M" ? -50 : -200);
      const bars = [];
      // Saved history holds closed candles only: the open live period and the right margin stay empty.
      for (let time = from, index = 0; time < Math.min(to, Math.max(anchor, savedCloseAt)) && index < 1000; time = shift(time, tf, 1), index += 1) {
        if (index === 80 || (!completeTail && !query.has("from") && time >= shift(to, tf, -4))) continue;
        const open = 100 + index % 30; const close = open + (index % 2 ? -1 : 1);
        bars.push({ openAt: time, closeAt: shift(time, tf, 1), open: String(open), high: String(open + 2), low: String(open - 2), close: String(close), volume: String(100 + index % 20 * 10), turnover: "20000" });
      }
      return route.fulfill({ json: { bars, from, to, latestAnchor: query.has("from") ? null : { closeAt: Math.max(anchor, savedCloseAt) }, nextCursor: null, coverage: { status: "observed_only" } } });
    }
    return route.fulfill({ json: {} });
  });
  return {
    reads, errors, writes, indicatorRequests, apiRequests, workspaceReadRevisions, failIndicators: (fail: boolean) => { indicatorFailure = fail; }, savedClosesTo: (closeAt: number) => { savedCloseAt = Math.max(savedCloseAt, closeAt); }, workspace: () => workspace, failWrite: () => { failNextWrite = true; },
    failWorkspaceReads: (fail: boolean) => { workspaceReadFailure = fail; }, replaceWorkspace: (next: ChartWorkspace) => { workspace = structuredClone(next); },
    conflictWrite: (authoritative?: ChartWorkspace) => { conflictNextWrite = true; conflictWorkspace = authoritative; },
    holdNextWrite: () => { let release!: () => void; nextWriteGate = new Promise<void>((resolve) => { release = resolve; }); return release; },
  };
}
const savedDivergence = (instanceId: string): ChartIndicator => ({
  computation: { instanceId, definitionId: "rsi-divergence", version: 1, params: { length: 14, leftBars: 3, rightBars: 2, maxLag: 1, maxDistance: 60, minMultiplicity: 2 } }, visible: true,
  presentation: { color: "#7e57c2", width: 1, lineStyle: "solid", overbought: 70, oversold: 30, bullishColor: "#22c55e", bearishColor: "#ef4444", bullishOpacity: 55, bearishOpacity: 65 },
});
async function divergencePixels(page: Page) {
  return plot(page).evaluate((host) => {
    let bands = 0;
    for (const canvas of host.querySelectorAll("canvas")) {
      const context = canvas.getContext("2d"); if (!context) continue;
      const { width, height } = canvas; const image = context.getImageData(0, 0, width, height).data;
      for (let x = 1; x < width; x += 4) {
        let full = true;
        for (let y = 2; y < height; y += Math.max(2, Math.floor(height / 16))) {
          const index = (y * width + x) * 4;
          const r=image[index]!,g=image[index+1]!,b=image[index+2]!;
          if (image[index+3]!<70 || !(r>g+50 && r>b+50 || g>r+50 && g>b+30)) { full = false; break; }
        }
        if (full) bands += 1;
      }
    }
    return { bands };
  });
}
async function divergenceBands(page: Page) {
  const box = (await plot(page).boundingBox())!;
  return plot(page).evaluate((host, params) => {
    const bands: { x: number; height: number }[] = [];
    for (const canvas of host.querySelectorAll("canvas")) {
      const context = canvas.getContext("2d"); if (!context) continue;
      const { width, height } = canvas; const image = context.getImageData(0, 0, width, height).data;
      const isBand = (x: number, y: number) => {
        const index = (y * width + x) * 4;
        return image[index + 3]! > 70 && image[index]! > image[index+1]! + 50 && image[index]! > image[index+2]! + 50;
      };
      for (let x = 0; x < width; x += 2) {
        let full = true;
        for (let y = 2; y < height; y += Math.max(2, Math.floor(height / 16))) if (!isBand(x, y)) { full = false; break; }
        if (full) {
          const ratio = canvas.getBoundingClientRect().width / canvas.width;
          bands.push({ x: canvas.getBoundingClientRect().left - params.x + x * ratio, height });
          break;
        }
      }
    }
    return bands;
  }, { x: box.x });
}
const plot = (page: Page) => page.getByRole("img", { name: /Свечи и объёмы/ });

async function chooseDrawing(page: Page, group: string, name: string) {
  await page.getByRole("button", { name: group, exact: true }).click();
  await page.getByRole("button", { name, exact: true }).click();
}

async function pricePane(page: Page) {
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  return (await plot(page).locator("tr").first().locator("td").nth(1).locator("canvas").first().boundingBox())!;
}

for (const [source, target] of [["1m", "5m"], ["1m", "1m"], ["5m", "1m"]] as const) test(`chart tools: off-center magnifier ${source} to ${target} restores target and centers both axes`, async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const to = 1796040000; const from = to - 200 * periods[source]!;
  const fixture = await chartFixture(page, { revision: 1, selectedInstrumentId: 1, pins: [], indicators: [], rsiPanelRatio: 0.25,
    views: { 1: { timeframe: source, from, to, priceRange: source === target ? { min: 90, max: 140 } : null } } });
  await page.goto("/chart");
  const pane = await pricePane(page);
  const targetSelect = page.getByLabel("Таймфрейм лупы");
  await targetSelect.selectOption(target);
  if (target !== "1m") await expect.poll(() => fixture.workspace().zoomTimeframe).toBe(target);
  await expect(page.getByLabel("Таймфрейм", { exact: true })).toHaveValue(source);
  const level = () => chooseDrawing(page, "Линии", "Горизонтальная линия");
  const x = Math.round(pane.x + pane.width * 0.27); const y = Math.round(pane.y + pane.height * 0.32);
  const points = () => fixture.workspace().drawingsByInstrument?.[1]?.map((drawing) => drawing.points[0]!);
  await level(); await page.mouse.click(x, y);
  await expect.poll(() => points()?.length).toBe(1);
  const anchor = points()![0]!;
  const before = fixture.reads.length;
  await page.getByRole("button", { name: "Лупа" }).click(); await page.mouse.click(x, y);
  await expect.poll(() => fixture.reads.length).toBeGreaterThan(before);
  await expect.poll(() => fixture.workspace().views[1]?.priceRange?.min).not.toBeNull();
  await expect(page.getByRole("button", { name: "Курсор", exact: true })).toHaveAttribute("aria-pressed", "true");
  const next = await pricePane(page);
  const view = fixture.workspace().views[1]!; const range = view.priceRange!;
  expect(view.timeframe).toBe(target);
  const capacity = Math.min(200, Math.floor(pane.width / 6));
  expect(view.to! - view.from!).toBe(capacity * periods[target]!);
  if (source === "5m") {
    const request = fixture.reads[before]!.query;
    expect(request.get("timeframe")).toBe(target);
    expect(Number(request.get("to")) - Number(request.get("from"))).toBeLessThanOrEqual((capacity + 1) * periods[target]!);
  }
  expect(Math.abs((range.min + range.max) / 2 - anchor.price)).toBeLessThan(0.00001);
  expect(Math.abs((view.from! + view.to! - periods[target]!) / 2 - anchor.time)).toBeLessThanOrEqual(1);
  await level(); await page.mouse.click(next.x + next.width / 2, next.y + next.height / 2);
  await expect.poll(() => points()?.length).toBe(2);
  const center = points()![1]!;
  expect(Math.abs(center.time - anchor.time)).toBeLessThanOrEqual((view.to! - view.from!) * 2 / next.width + 1);
  expect.soft(Math.abs(center.price - anchor.price)).toBeLessThanOrEqual((range.max - range.min) * 2 / next.height);
  // Canvas pixel centers: x = width - 1 - (lastLogical - logical + 0.5) * spacing.
  const clickedTime = from + ((x - pane.x + 1) / pane.width * 200 - 0.5) * periods[source]!;
  expect.soft(Math.abs(anchor.time - clickedTime)).toBeLessThanOrEqual(1);
  await page.reload(); await pricePane(page); await expect(targetSelect).toHaveValue(target);
  expect(fixture.errors).toEqual([]);
});

test("chart tools: Escape cancels a preview; saved trend survives reload and pair switch until erased", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const fixture = await chartFixture(page, { revision: 1, selectedInstrumentId: 1, indicators: [], rsiPanelRatio: 0.25,
    pins: [1, 2].map((instrumentId) => ({ instrumentId, color: null })), views: {
      1: { timeframe: "1m", from: 1796028000, to: 1796040000, priceRange: { min: 90, max: 140 } },
    } });
  await page.goto("/chart");
  const pane = await pricePane(page); const x = pane.x + 180; const y = pane.y + 140;
  const trend = () => chooseDrawing(page, "Линии", "Отрезок");
  const edits = () => fixture.writes.filter(({ operation }) => operation.kind === "drawings");
  await trend(); await page.mouse.click(x, y); await page.mouse.move(x + 120, y + 80); await page.keyboard.press("Escape");
  await expect(page.getByRole("button", { name: "Курсор", exact: true })).toHaveAttribute("aria-pressed", "true");
  await page.mouse.click(x + 120, y + 80); expect(edits()).toHaveLength(0);
  await trend(); await page.mouse.click(x, y); await page.mouse.click(x + 240, y + 120);
  await expect.poll(() => fixture.workspace().drawingsByInstrument?.[1]?.length).toBe(1);
  const saved = fixture.workspace().drawingsByInstrument![1]![0]!;
  expect(saved.kind).toBe("trend"); expect(saved.points).toHaveLength(2);
  await page.reload(); await pricePane(page);
  await page.getByRole("button", { name: "Открыть ETHUSDT, other" }).click();
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT/); await pricePane(page);
  await chooseDrawing(page, "Линии", "Горизонтальная линия"); await page.mouse.click(x, y);
  await expect.poll(() => fixture.workspace().drawingsByInstrument?.[2]?.map((item) => item.kind)).toEqual(["horizontal"]);
  await page.getByRole("button", { name: "Открыть BTCUSDT, bybit" }).click();
  await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT/); await pricePane(page);
  expect(fixture.workspace().drawingsByInstrument?.[1]).toEqual([saved]);
  await page.getByRole("button", { name: "Удалить фигуру" }).click(); await page.mouse.click(x + 120, y + 60);
  await expect.poll(() => edits().length).toBe(3);
  expect(fixture.workspace().drawingsByInstrument?.[1] ?? []).toEqual([]);
  expect(fixture.workspace().drawingsByInstrument?.[2]).toHaveLength(1); expect(edits()).toHaveLength(3);
  expect(fixture.errors).toEqual([]);
});

test("chart tools: seven grouped drawings and independent position zone styles", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const fixture = await chartFixture(page); await page.goto("/chart");
  const pane = await pricePane(page); const x = pane.x + 150; const y = pane.y + pane.height / 2;
  const tools = [
    ["Линии", "Отрезок", "trend", 2], ["Линии", "Горизонтальная линия", "horizontal", 1], ["Линии", "Горизонтальный луч", "horizontalRay", 1],
    ["Позиции", "Short Position", "shortPosition", 3], ["Позиции", "Long Position", "longPosition", 3],
    ["Измерения", "Price Range", "priceRange", 2], ["Измерения", "Date Range", "dateRange", 2],
  ] as const;
  const bar = page.getByRole("group", { name: "Стиль фигуры" });
  const saved = () => fixture.workspace().drawingsByInstrument?.[1] ?? [];
  for (const [index, [group, label, kind, count]] of tools.entries()) {
    await chooseDrawing(page, group, label); await page.mouse.click(x + index * 40, y);
    if (count > 1) await page.mouse.click(x + index * 40 + 180, y + (kind === "shortPosition" ? 90 : -90));
    await expect.poll(() => saved()[index]?.kind).toBe(kind);
    const points = saved()[index]!.points; expect(points).toHaveLength(count);
    await expect(bar).toBeVisible(); await expect(bar.getByLabel("Цвет зоны риска")).toHaveCount(count === 3 ? 1 : 0);
    if (count === 3) {
      const direction = kind === "shortPosition" ? -1 : 1;
      expect((points[1]!.price - points[0]!.price) * direction).toBeGreaterThan(0);
      expect((points[0]!.price - points[2]!.price) * direction).toBeGreaterThan(0);
      expect(points[2]!.time).toBe(points[0]!.time);
      const stopColor = direction === 1 ? "#ef1234" : "#ab1234";
      await bar.getByLabel("Цвет зоны риска").fill(stopColor); await bar.getByLabel("Цвет зоны цели").fill("#34aa78");
      await expect.poll(() => fixture.workspace().drawingDefaults?.[kind]).toMatchObject({ stopColor, targetColor: "#34aa78" });
      expect(saved()[index]).toMatchObject({ stopColor, targetColor: "#34aa78", points });
    }
  }
  expect(saved()[3]?.stopColor).toBe("#ab1234"); expect(saved()[4]?.stopColor).toBe("#ef1234");
  expect(saved()).toHaveLength(7); expect(fixture.errors).toEqual([]);
});

test("chart tools: editing one level preserves its sibling and defaults survive selection, deletion, reload and pair switch", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const fixture = await chartFixture(page, { revision: 1, selectedInstrumentId: 1, pins: [{ instrumentId: 2, color: null }], indicators: [], rsiPanelRatio: 0.25, views: {} });
  await page.goto("/chart"); const pane = await pricePane(page);
  const draw = async (offset: number) => { await chooseDrawing(page, "Линии", "Горизонтальная линия"); await page.mouse.click(pane.x + 200, pane.y + offset); };
  const bar = page.getByRole("group", { name: "Стиль фигуры" });
  await draw(170); await expect(bar).toBeVisible();
  await expect.poll(() => fixture.workspace().drawingsByInstrument?.[1]?.length).toBe(1);
  const original = fixture.workspace().drawingsByInstrument![1]![0]!;
  await draw(300); await bar.getByLabel("Цвет линии").fill("#aabbcc");
  await bar.getByLabel("Толщина линии").selectOption("5"); await bar.getByLabel("Тип линии").selectOption("dashed");
  const style = { color: "#aabbcc", lineStyle: "dashed", width: 5 };
  await expect.poll(() => fixture.workspace().drawingDefaults?.horizontal).toMatchObject(style);
  expect(fixture.workspace().drawingsByInstrument?.[1]?.[0]).toEqual(original);
  expect(fixture.workspace().drawingsByInstrument?.[1]?.[1]).toMatchObject(style);
  await page.mouse.click(pane.x + 260, pane.y + 170); await expect(bar.getByLabel("Цвет линии")).toHaveValue(original.color);
  const remove = bar.getByRole("button", { name: "Удалить выбранную фигуру" });
  await remove.click(); await page.mouse.click(pane.x + 260, pane.y + 300); await remove.click();
  await expect.poll(() => fixture.workspace().drawingsByInstrument?.[1]).toBeUndefined();
  expect(fixture.workspace().drawingDefaults?.horizontal).toMatchObject(style);
  await page.reload(); await pricePane(page); await page.getByRole("button", { name: "Открыть ETHUSDT, other" }).click();
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT/); await pricePane(page);
  await draw(250); await expect.poll(() => fixture.workspace().drawingsByInstrument?.[2]?.[0]).toMatchObject(style);
  expect(fixture.errors).toEqual([]);
});

test("chart tools: compact borderless controls and no narrow viewport overflow", async ({ page }) => {
  const fixture = await chartFixture(page); await page.goto("/chart");
  for (const width of [1280, 375, 320]) {
    await page.setViewportSize({ width, height: 812 }); await pricePane(page);
    const toolbar = page.getByRole("button", { name: "Лупа" }).locator("../..");
    const metrics = await toolbar.evaluate((row) => {
      const style = getComputedStyle(row);
      return { height: row.getBoundingClientRect().height, padding: [style.paddingTop, style.paddingBottom],
        controls: Array.from(row.querySelectorAll('[data-slot="select-trigger"], :scope > button[aria-label^="Выбрать инструмент"]'), (control) => {
          const css = getComputedStyle(control); return [css.paddingTop, css.paddingBottom, css.borderTopWidth];
        }), overflow: document.documentElement.scrollWidth - innerWidth };
    });
    expect(metrics.controls).toEqual(Array.from({ length: 3 }, () => ["0px", "0px", "0px"]));
    expect(metrics.padding).toEqual(["0px", "0px"]); expect(metrics.height).toBeLessThanOrEqual(width < 768 ? 73 : 37);
    expect(metrics.overflow).toBeLessThanOrEqual(0);
    await expect(page.getByRole("button", { name: "Удалить фигуру" })).toBeInViewport();
    if (width === 320) {
      const pane = await pricePane(page); await chooseDrawing(page, "Позиции", "Long Position");
      await page.mouse.click(pane.x + 40, pane.y + 240); await page.mouse.click(pane.x + 135, pane.y + 160);
      await expect(page.getByLabel("Цвет зоны цели")).toBeInViewport();
      await expect(page.getByRole("button", { name: "Удалить выбранную фигуру" })).toBeInViewport();
      expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
    }
  }
  expect(fixture.errors).toEqual([]);
});
test("vertical field release preserves the last rendered candle position", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await chartFixture(page); await page.goto("/chart");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  const rect = (await plot(page).boundingBox())!;
  const candleY = () => plot(page).evaluate((host) => {
    const canvas = host.querySelectorAll("tr")[0]!.querySelectorAll("td")[1]!.querySelector("canvas")!;
    const {data} = canvas.getContext("2d")!.getImageData(0, 0, canvas.width, canvas.height); let sum = 0; let count = 0;
    for (let i = 0; i < data.length; i += 4) if (data[i+1]! > data[i]! * 1.3 && data[i+1]! > data[i+2]! * 1.1 && data[i+3]! > 200) { sum += Math.floor(i / 4 / canvas.width); count++; }
    return sum / count;
  });
  await page.mouse.move(rect.x + 400, rect.y + 250); await page.mouse.down(); await page.mouse.move(rect.x + 400, rect.y + 340, { steps: 12 }); await page.waitForTimeout(100);
  const before = await candleY(); await page.mouse.up(); await page.waitForTimeout(300); const after = await candleY();
  expect(Math.abs(after - before)).toBeLessThan(1);
});
async function canvasPixels(page: Page) {
  return plot(page).evaluate((host) => {
    let green = 0; let red = 0; let dark = 0; let light = 0;
    for (const canvas of host.querySelectorAll("canvas")) {
      const data = canvas.getContext("2d")!.getImageData(0, 0, canvas.width, canvas.height).data;
      for (let index = 0; index < data.length; index += 4) {
        const r = data[index]!; const g = data[index + 1]!; const b = data[index + 2]!;
        if (data[index + 3]! < 200) continue;
        if (g > r * 1.3 && g > b * 1.1) green += 1;
        if (r > g * 1.3 && r > b * 1.2) red += 1;
        if (r < 40 && g < 40 && b < 40) dark += 1;
        if (r > 235 && g > 235 && b > 235) light += 1;
      }
    }
    return { green, red, dark, light };
  });
}

test("real Canvas colors, native drag/release, wheel debounce and theme preserve loaded context", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const { reads, errors } = await chartFixture(page);
  await page.goto("/chart");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  await expect(page.getByText(/Свечей в кеше/)).toHaveCount(0);
  expect(reads).toHaveLength(1); expect(reads[0]!.query.has("from")).toBe(false); expect(reads[0]!.authenticated).toBe(true);
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  const darkPixels = await canvasPixels(page); expect(darkPixels.red).toBeGreaterThan(100); expect(darkPixels.dark).toBeGreaterThan(1000);
  const rect = (await plot(page).boundingBox())!;
  await page.mouse.move(rect.x + 200, rect.y + 140);
  await expect(page.getByLabel("Свеча под курсором")).not.toBeEmpty();
  await page.mouse.down(); await page.mouse.move(rect.x + 700, rect.y + 140, { steps: 12 });
  await page.waitForTimeout(300); expect(reads).toHaveLength(1);
  await page.mouse.up(); await expect.poll(() => reads.length).toBeGreaterThan(1);
  const beforeWheel = reads.length;
  await page.mouse.move(rect.x + 400, rect.y + 180);
  const wheelStarted = Date.now();
  for (let index = 0; index < 3; index += 1) { await page.mouse.wheel(0, 400); await page.waitForTimeout(50); }
  expect(reads.length).toBe(beforeWheel);
  await page.waitForTimeout(350);
  for (const read of reads.slice(beforeWheel)) expect(read.at - wheelStarted).toBeGreaterThanOrEqual(250);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  const beforeTheme = reads.length;
  await page.getByLabel("Тема интерфейса").selectOption("light");
  await expect.poll(async () => (await canvasPixels(page)).light).toBeGreaterThan(1000);
  const lightPixels = await canvasPixels(page); expect(lightPixels.green).toBeGreaterThan(100); expect(lightPixels.red).toBeGreaterThan(100);
  await page.waitForTimeout(300); expect(reads, reads.map((read) => read.query.toString()).join("\n")).toHaveLength(beforeTheme);
  expect(errors).toEqual([]);
});

test("IANA tick accents update real Canvas labels without reads, recreation or moving the UTC window", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  await page.addInitScript(() => {
    const state = window as unknown as { __chartAxisLabels: { text: string; bold: boolean; x: number; canvas: HTMLCanvasElement }[] };
    state.__chartAxisLabels = [];
    const originalFillText = Reflect.get<CanvasRenderingContext2D, "fillText">(CanvasRenderingContext2D.prototype, "fillText");
    const originalClearRect = Reflect.get<CanvasRenderingContext2D, "clearRect">(CanvasRenderingContext2D.prototype, "clearRect");
    CanvasRenderingContext2D.prototype.clearRect = function (...args) {
      if (this.canvas.closest('[role="img"][aria-label^="Свечи и объёмы"]')) state.__chartAxisLabels = state.__chartAxisLabels.filter((label) => label.canvas !== this.canvas);
      Reflect.apply(originalClearRect, this, args);
    };
    CanvasRenderingContext2D.prototype.fillText = function (...args) {
      const [text, x, y] = args;
      const host = this.canvas.closest('[role="img"][aria-label^="Свечи и объёмы"]');
      const rect = this.canvas.getBoundingClientRect(); const hostRect = host?.getBoundingClientRect();
      if (host && hostRect && rect.top > hostRect.top && rect.bottom <= hostRect.bottom + 1 && y >= 0 && y < this.canvas.height) {
        state.__chartAxisLabels.push({ text, bold: this.font.includes("bold"), x, canvas: this.canvas });
      }
      Reflect.apply(originalFillText, this, args);
    };
  });
  const fixture = await chartFixture(page);
  const labels = (page: Page) => page.evaluate(() => (window as unknown as { __chartAxisLabels: { text: string; bold: boolean; x: number }[] }).__chartAxisLabels.map(({ text, bold, x }) => ({ text, bold, x })));
  const from = Date.UTC(2024, 0, 1, 21, 0) / 1000; const to = from + 24 * 3600;
  const dateLabel = (zone: string) => new Intl.DateTimeFormat("ru-RU", { timeZone: zone, day: "numeric", month: "short" }).format(new Date(Date.UTC(2024, 0, 2, 5, 0)));
  await page.goto(`/chart?${new URLSearchParams({ instrumentId: "2", tf: "1h", from: String(from), to: String(to) })}`);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect.poll(async () => (await labels(page)).some((label) => label.text === dateLabel("Europe/Berlin"))).toBe(true);
  const initial = await labels(page);
  expect([...new Set(initial.filter((label) => label.bold).map((label) => label.text))]).toEqual([dateLabel("Europe/Berlin")]);
  expect(initial.some((label) => label.text === "00:00" && label.bold)).toBe(false);
  const reads = fixture.reads.length;
  await page.evaluate(() => {
    const state = window as unknown as { __chartAxisCanvases: HTMLCanvasElement[] };
    state.__chartAxisCanvases = [...document.querySelectorAll<HTMLCanvasElement>('[role="img"][aria-label^="Свечи и объёмы"] canvas')];
  });
  await page.evaluate(async () => {
    const state = window as unknown as { __chartAxisLabels: unknown[] };
    state.__chartAxisLabels = [];
    const settings = JSON.parse(window.localStorage.getItem("interface-datetime-settings-v1") ?? "{}") as Record<string, unknown>;
    const modulePath = "/src/lib/datetime-format.ts";
    const { applyInterfaceSettings } = await import(modulePath) as typeof import("../src/lib/datetime-format");
    applyInterfaceSettings({ ...settings, timezone: "America/New_York" });
  });
  await expect.poll(async () => (await labels(page)).some((label) => label.text === dateLabel("America/New_York") && label.bold)).toBe(true);
  const updated = await labels(page);
  expect([...new Set(updated.filter((label) => label.bold).map((label) => label.text))]).toEqual([dateLabel("America/New_York")]);
  expect(updated.some((label) => label.text === "05:00" && label.bold)).toBe(false);
  expect(updated.find((label) => label.bold)?.x).not.toBe(initial.find((label) => label.bold)?.x);
  expect(await page.evaluate(() => {
    const state = window as unknown as { __chartAxisCanvases: HTMLCanvasElement[] };
    const current = [...document.querySelectorAll('[role="img"][aria-label^="Свечи и объёмы"] canvas')];
    return current.length === state.__chartAxisCanvases.length && current.every((canvas, index) => canvas === state.__chartAxisCanvases[index]);
  })).toBe(true);
  expect(fixture.reads.length).toBe(reads);
  expect(fixture.reads.every((read) => read.query.get("from") === String(from) && read.query.get("to") === String(to))).toBe(true);
  expect(fixture.errors).toEqual([]);
});

test("cold window shows checked-page progress beside usable candles until the target is complete", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const fixture = await chartFixture(page);
  const from = directChartRange.from; const to = from + 600 * 300;
  const releases = new Map<number, () => void>(); const historyReads: URLSearchParams[] = [];
  await page.route("**/v1/chart/bars?*", async (route) => {
    const query = new URL(route.request().url()).searchParams; historyReads.push(query);
    const pageFrom = Number(query.get("from")); const pageTo = Number(query.get("to"));
    if (pageFrom === from + 200 * 300 || pageFrom === from + 400 * 300) await new Promise<void>((resolve) => { releases.set(pageFrom, resolve); });
    const bars = pageFrom === from ? [{ openAt: pageFrom, closeAt: pageFrom + 300, open: "100", high: "102", low: "98", close: "101", volume: "8", turnover: "808" }] : [];
    return route.fulfill({ json: { bars, from: pageFrom, to: pageTo, latestAnchor: null, nextCursor: null, coverage: { status: "observed_only" } } });
  });
  await page.goto(`/chart${directChartSearch({ to: String(to) })}`);
  const progress = page.getByRole("status", { name: "Прогресс истории" });
  await expect(progress).toHaveText("Проверено 200 из 600 периодов…");
  await expect(plot(page)).toBeVisible(); await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(0);
  const rect = (await plot(page).boundingBox())!; await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2);
  await page.mouse.down(); await page.mouse.move(rect.x + rect.width / 2 + 100, rect.y + rect.height / 2, { steps: 4 });
  await page.waitForTimeout(250); expect(historyReads).toHaveLength(2); await page.mouse.up();
  await expect.poll(() => releases.has(from + 200 * 300)).toBe(true); releases.get(from + 200 * 300)!();
  await expect(progress).not.toHaveText("Проверено 200 из 600 периодов…");
  await expect(progress).toHaveText(/Проверено \d+ из \d+ периодов…/);
  const pending = [...releases.keys()].find((pageFrom) => pageFrom !== from + 200 * 300)!;
  await expect.poll(() => releases.has(pending)).toBe(true); releases.get(pending)!();
  await expect(progress).toHaveCount(0); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.errors).toEqual([]);
});

test("partial saved candle keeps real OHLCV, quality tooltip and bounded coverage summary", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 });
  const fixture = await chartFixture(page);
  const from = Date.UTC(2024, 1, 1) / 1000; const closeAt = Date.UTC(2024, 2, 1) / 1000; const to = Date.UTC(2024, 3, 1) / 1000;
  const coverageReads: string[] = [];
  await page.route("**/v1/chart/bars?*", (route) => {
    coverageReads.push(new URL(route.request().url()).search);
    return route.fulfill({ json: {
    bars: [{ openAt: from, closeAt, open: "10.001", high: "12.001", low: "9.001", close: "11.001", volume: "8", turnover: "88", complete: false, quality: { missingMinutes: 3, noTradeMinutes: 2 } }],
    from, to, latestAnchor: null, nextCursor: null,
    coverage: { status: "observed_only", missingMinutes: 3, noTradeMinutes: 2, incompleteBars: 1, unknownRanges: [] },
    } });
  });
  await page.goto(`/chart?${new URLSearchParams({ instrumentId: "2", tf: "1M", from: String(from), to: String(to) })}`);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect(page.getByRole("status", { name: "Покрытие текущего окна" })).toHaveText("Отсутствует минут: 3 · Подтверждённое отсутствие торговли: 2 мин · Неполных сохранённых свечей: 1");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(0);
  const rect = (await plot(page).boundingBox())!;
  await page.mouse.move(rect.x + rect.width / 2, rect.y + rect.height / 2);
  await expect(page.getByLabel("Свеча под курсором")).toContainText("Неполная сохранённая свеча: отсутствует минут — 3");
  await expect(page.getByLabel("Свеча под курсором")).toContainText("O 10.001");
  expect(coverageReads).toHaveLength(1); expect(coverageReads[0]).toContain("tf=1M".replace("tf=", "timeframe=")); expect(fixture.errors).toEqual([]);
});

test("saved no-trade and unknown empty windows keep whitespace with distinct explanations", async ({ page }) => {
  const fixture = await chartFixture(page);
  let unknown = false;
  await page.route("**/v1/chart/bars?*", (route) => route.fulfill({ json: {
    bars: [], from: directChartRange.from, to: directChartRange.to, latestAnchor: null, nextCursor: null,
    coverage: unknown
      ? { status: "observed_only", missingMinutes: 0, noTradeMinutes: 0, incompleteBars: 0, unknownRanges: [directChartRange] }
      : { status: "observed_only", missingMinutes: 0, noTradeMinutes: 20, incompleteBars: 0, unknownRanges: [] },
  } }));
  await page.goto(`/chart${directChartSearch()}`);
  await expect(page.getByText("В выбранном окне сохранено подтверждённое отсутствие торговли.", { exact: false })).toBeVisible();
  await expect(page.getByRole("status", { name: "Покрытие текущего окна" })).toHaveText("Подтверждённое отсутствие торговли: 20 мин");
  expect((await canvasPixels(page)).green).toBe(0);
  unknown = true; await navigateChartContext(page, directChartSearch({ instrumentId: "1" }));
  await expect(page.getByText("В выбранном окне нет сохранённого подтверждения покрытия.", { exact: false })).toBeVisible();
  await expect(page.getByRole("status", { name: "Покрытие текущего окна" })).toHaveText("Неизвестное покрытие: 1 интервалов");
  expect((await canvasPixels(page)).green).toBe(0); expect(fixture.errors).toEqual([]);
});

interface BrowserLiveSession {
  instrumentId: number; timeframe: string; closed: boolean; authenticated: boolean; credentials: RequestCredentials | undefined;
  send: (event: string, value: unknown) => void; close: () => void;
}
interface BrowserLiveFixture { sessions: BrowserLiveSession[] }
async function setupContextFixture(page: Page, prepare?: (context: ReturnType<typeof chartSetupContextFixture>) => void) {
  const reads: { id: number; authenticated: boolean }[] = []; const mutations: string[] = [];
  await page.route("**/v1/**", async (route) => {
    const request = route.request(); const url = new URL(request.url());
    if (request.method() !== "GET") mutations.push(url.pathname);
    if (url.pathname.startsWith("/v1/chart/setup-context/")) {
      const id = Number(url.pathname.split("/").at(-1)); reads.push({ id, authenticated: request.headers()["x-platform-request"] === "1" });
      if (id === 404) return route.fulfill({ status: 404, json: { error: "setup_not_found" } });
      const context = chartSetupContextFixture(id); if (id === 42) context.view = { status: "unavailable", reason: "not_saved" };
      prepare?.(context);
      return route.fulfill({ json: context });
    }
    if (url.pathname === "/v1/algorithms") return route.fulfill({ json: { algorithms: [{ id: "price_volume_spike", name: "Saved fixture", version: "1", description: "", enabled: true, params: {}, fields: [] }] } });
    if (url.pathname === "/v1/setups/outcomes/refresh") return route.fulfill({ json: { snapshotId: 42, observedThroughUnix: 1_796_040_000, processed: 0, computed: 0, updated: 0, nextCursor: null } });
    if (url.pathname === "/v1/setups/analytics/studies") return route.fulfill({ json: { studies: [] } });
    if (url.pathname === "/v1/setups/analytics") return route.fulfill({ json: { totals: { selected: 0, gatePassed: 0, closed: 0, meanR: null }, studies: [], setups: [] } });
    if (url.pathname === "/v1/setups") return route.fulfill({ json: { setups: [41, 42].map((id) => ({ id, symbol: id === 41 ? "ETHUSDT" : "OLDUSDT", exchange: "other", category: "linear", algorithmId: "price_volume_spike", algorithmVersion: "saved-v1", closePrice: "100", openTimeUnix: 1_796_020_000, closeTimeUnix: 1_796_025_037, params: {}, recommendation: null, tradeOutcome: null })), total: 2, offset: 0, limit: 25, snapshotId: 42 } });
    return route.fallback();
  });
  return { reads, mutations };
}

const directChartRange = { from: 1_796_022_000, to: 1_796_028_000 };
const savedSetupRange = { from: directChartRange.from + 300, to: directChartRange.to + 300 };
const directChartSearch = (patch: Record<string, string> = {}) => `?${new URLSearchParams({ instrumentId: "2", tf: "5m", from: String(directChartRange.from), to: String(directChartRange.to), ...patch })}`;
// Exercise query-only SPA transitions (including CandleChart's lazy initialView), not document reloads.
async function navigateChartContext(page: Page, search: string) {
  await page.evaluate((query) => {
    const state = window.history.state as { idx?: number } | null; const nextState = { ...state, idx: (state?.idx ?? 0) + 1 };
    window.history.pushState(nextState, "", `/chart${query}`);
    window.dispatchEvent(new PopStateEvent("popstate", { state: nextState }));
  }, search);
}
const nonCandleChartRequests = (requests: { path: string }[]) => requests.filter(({ path }) => path.startsWith("/v1/chart/") && path !== "/v1/chart/bars");
const passiveWorkspaceRead = { path: "/v1/chart/workspace", method: "GET", authenticated: true };

interface SavedCauseFixture {
  [key: string]: SavedJson;
  id: string; label: string; anchorAt: number; availableAt: number; price: string;
  indicator: { id: string; version: number; params: Record<string, number | string> };
  end: { at: number; price: string };
}
const frozenPersonalCause = (): SavedCauseFixture => ({ id: "frozen-proof:001", label: "Immutable fixture α", anchorAt: directChartRange.from + 1837, availableAt: directChartRange.from + 2700, price: "112.25000001",
  indicator: { id: "pivot-high-ray", version: 1, params: { rightMinutes: 5, leftMinutes: 5 } }, end: { at: directChartRange.from + 2437, price: "118.75000009" } });
const personalPivot = (instanceId = "today-pivot"): ChartIndicator => ({ computation: { instanceId, definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 5, rightMinutes: 5 } }, visible: true,
  presentation: { color: "#ff00ff", width: 5, lineStyle: "dashed", overbought: 70, oversold: 30 } });
interface CauseDrawSample { kind: "arc" | "stroke"; color: string; width: number; dash: number[]; x: number; y: number; radius: number }
/** Read actual Canvas calls only. No engine handles, synthetic hits, animation hooks or retained DOM
 * references: one WeakMap and a 48-item numeric ring belong to this isolated browser document. */
async function installCauseDrawProbe(page: Page) {
  await page.addInitScript(() => {
    const samples: CauseDrawSample[] = []; (window as unknown as { __causeDrawSamples: CauseDrawSample[] }).__causeDrawSamples = samples;
    const starts = new WeakMap<CanvasRenderingContext2D, { x: number; y: number }>(); const prototype = CanvasRenderingContext2D.prototype;
    const append = (context: CanvasRenderingContext2D, kind: CauseDrawSample["kind"], x: number, y: number, radius = 0) => {
      const host = context.canvas.closest('[role="img"][aria-label^="Свечи и объёмы"]'); if (!host) return;
      const box = context.canvas.getBoundingClientRect(); if (Math.abs(box.top - host.getBoundingClientRect().top) > 1 || !box.width || !box.height) return;
      const point = context.getTransform().transformPoint(new DOMPoint(x, y)); const color = kind === "arc" ? context.fillStyle : context.strokeStyle; if (typeof color !== "string") return;
      samples.push({ kind, color, width: context.lineWidth, dash: context.getLineDash(), x: box.left + point.x * box.width / context.canvas.width, y: box.top + point.y * box.height / context.canvas.height, radius });
      if (samples.length > 48) samples.shift();
    };
    const begin = Object.getOwnPropertyDescriptor(prototype, "beginPath")!.value as CanvasRenderingContext2D["beginPath"]; prototype.beginPath = function () { starts.delete(this); return begin.call(this); };
    const move = Object.getOwnPropertyDescriptor(prototype, "moveTo")!.value as CanvasRenderingContext2D["moveTo"]; prototype.moveTo = function (x, y) { starts.set(this, { x, y }); return move.call(this, x, y); };
    const stroke = Object.getOwnPropertyDescriptor(prototype, "stroke")!.value as CanvasRenderingContext2D["stroke"]; prototype.stroke = function (path?: Path2D) {
      const start = starts.get(this); if (start && this.lineWidth >= 2 && path === undefined) append(this, "stroke", start.x, start.y);
      Reflect.apply(stroke, this, path === undefined ? [] : [path]);
    };
    const arc = Object.getOwnPropertyDescriptor(prototype, "arc")!.value as CanvasRenderingContext2D["arc"]; prototype.arc = function (x, y, radius, startAngle, endAngle, counterclockwise) {
      if (radius >= 2.5 && radius <= 4.5) append(this, "arc", x, y, radius);
      return arc.call(this, x, y, radius, startAngle, endAngle, counterclockwise);
    };
  });
}
const causeDrawSamples = (page: Page) => page.evaluate(() => (window as unknown as { __causeDrawSamples: CauseDrawSample[] }).__causeDrawSamples);
async function expectFrozenCauseRaw(page: Page, cause: SavedCauseFixture) {
  expect(JSON.parse((await page.getByLabel("Сохранённые причины", { exact: true }).textContent())!)).toEqual([cause]);
}

test("saved setup opens at saved entry with personal computations but no forced cause or position Canvas rendering", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page); await installCauseDrawProbe(page);
  const cause = frozenPersonalCause(); const pivot = personalPivot(); const rsi = savedRsi("today-rsi", 17, "#00ffff"); rsi.presentation.lineStyle = "dotted"; rsi.presentation.width = 3;
  const hidden = { ...savedRsi("hidden-personal", 42), visible: false }; const normal = indicatorWorkspace([pivot, rsi, hidden]); normal.rsiPanelRatio = 0.37; normal.pins = [{ instrumentId: 1, color: "#123456" }]; normal.views[2] = { timeframe: "1h", from: 0, to: 36000, priceRange: { min: 1, max: 2 } };
  const fixture = await chartFixture(page, normal, (response) => {
    for (const result of response.instances) if (result.instance.definitionId === "pivot-high-ray") result.objects = [{ id: cause.id, anchorAt: response.scope.from + 1200, availableAt: response.scope.from + 1500, price: "106.50000002", endedAt: response.scope.from + 4800, endAvailableAt: response.scope.from + 4860, activeAtFrom: false }];
  });
  await setupContextFixture(page, (context) => { context.causes = { status: "available", value: [cause] }; });
  await page.goto("/chart?setupId=41&instrumentId=1&tf=bad"); await expect(page.getByLabel("Состояние индикаторов")).toContainText(": готов"); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.workspaceReadRevisions).toEqual([7]); expect(fixture.indicatorRequests).toHaveLength(2); expect(fixture.indicatorRequests.map(({ instances }) => instances)).toEqual([[rsi.computation], [pivot.computation]]); expect(fixture.indicatorRequests.every(({ scope, authenticated }) => scope.instrumentId === 2 && scope.timeframe === "5m" && scope.from === savedSetupRange.from && scope.to === savedSetupRange.to && authenticated)).toBe(true);
  await expect(page.getByLabel("Текущий пользовательский слой")).toContainText("а не доказанная причина исторического сетапа");
  expect(Object.fromEntries(fixture.reads[0]!.query)).toEqual({ instrumentId: "2", timeframe: "5m", from: String(savedSetupRange.from), to: String(savedSetupRange.to) });
  const rsiStroke = plot(page).locator("svg[data-chart-rsi] path"); await expect(rsiStroke).toHaveCount(1); await expect(rsiStroke).toHaveAttribute("stroke", "#00ffff"); await expect(rsiStroke).toHaveAttribute("stroke-width", "3"); await expect(rsiStroke).toHaveAttribute("stroke-dasharray", "3 6"); await expect.poll(() => renderedRsiRatio(page)).toBeCloseTo(0.37, 2);
  await expectFrozenCauseRaw(page, cause); expect((await causeDrawSamples(page)).filter(({ kind }) => kind === "arc")).toEqual([]);
  await expect(page.getByLabel("Момент открытия графика")).toContainText("Вход по сохранённому исходу");
  await expect(page.getByLabel("Сохранённая позиция")).toHaveCount(0); await expect(page.getByLabel("Статус сохранённых причин")).toHaveCount(0); await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toHaveCount(0); await expect(page.getByLabel("Состояние live-потока")).toHaveText("Live: отключён для контекста");
  expect(fixture.indicatorRequests).toHaveLength(2); expect(fixture.writes).toEqual([]); expect(fixture.workspace()).toEqual(normal); expect(await liveSessions(page)).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("saved setup different typed params, version, hidden, unknown and ambiguous causes never force rendering or add computations", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page); await installCauseDrawProbe(page);
  let cause = frozenPersonalCause(); const pivot = personalPivot(); const rsi = savedRsi("neutral-current-rsi", 17);
  const cases = [
    { name: "different params", indicator: { ...cause.indicator, params: { leftMinutes: 6, rightMinutes: 5 } }, personal: [pivot, rsi] },
    { name: "typed string is not a number", indicator: { ...cause.indicator, params: { leftMinutes: "5", rightMinutes: 5 } }, personal: [pivot, rsi] },
    { name: "different version", indicator: { ...cause.indicator, version: 2 }, personal: [pivot, rsi] },
    { name: "hidden exact match", indicator: cause.indicator, personal: [{ ...pivot, visible: false }, rsi] },
    { name: "unknown definition", indicator: { ...cause.indicator, id: "not-in-current-registry" }, personal: [pivot, rsi] },
    { name: "two visible exact matches", indicator: cause.indicator, personal: [pivot, { ...personalPivot("second-current-pivot"), presentation: { ...pivot.presentation, color: "#ffaa00" } }, rsi] },
  ];
  const fixture = await chartFixture(page); await setupContextFixture(page, (context) => { context.causes = { status: "available", value: [cause] }; });
  for (const [index, scenario] of cases.entries()) {
    cause = { ...frozenPersonalCause(), indicator: scenario.indicator }; const normal = indicatorWorkspace(scenario.personal); fixture.replaceWorkspace(normal); const before = fixture.indicatorRequests.length;
    await page.goto(`/chart?setupId=${51 + index}`); await expect(page.getByLabel("Состояние индикаторов"), scenario.name).toContainText(": готов"); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
    const expected = scenario.personal.filter(({ visible }) => visible).map(({ computation }) => computation).sort((a, b) => Number(a.definitionId === "pivot-high-ray") - Number(b.definitionId === "pivot-high-ray"));
    expect(fixture.workspaceReadRevisions).toHaveLength(index + 1); expect(fixture.indicatorRequests.slice(before), scenario.name).toHaveLength(expected.length); expect(fixture.indicatorRequests.slice(before).map(({ instances }) => instances)).toEqual(expected.map((instance) => [instance])); expect(fixture.indicatorRequests.slice(before).every(({ scope, authenticated }) => scope.instrumentId === 2 && scope.timeframe === "5m" && scope.from === savedSetupRange.from && scope.to === savedSetupRange.to && authenticated)).toBe(true);
    await expectFrozenCauseRaw(page, cause); expect((await causeDrawSamples(page)).filter(({ kind }) => kind === "arc"), scenario.name).toEqual([]);
    expect(fixture.writes).toEqual([]); expect(fixture.workspace()).toEqual(normal); expect(await liveSessions(page)).toHaveLength(0); await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toHaveCount(0);
  }
  expect(fixture.errors).toEqual([]);
});

test("saved setup workspace failure keeps candles available without position/causes; workspace retry differs from computation retry", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page); await installCauseDrawProbe(page);
  const cause = frozenPersonalCause(); const normal = indicatorWorkspace([personalPivot(), savedRsi("retry-saved-rsi", 31)]); normal.rsiPanelRatio = 0.41;
  const fixture = await chartFixture(page, normal); fixture.failWorkspaceReads(true); fixture.failIndicators(true); await setupContextFixture(page, (context) => { context.causes = { status: "available", value: [cause] }; });
  await page.goto("/chart?setupId=41"); const warning = page.getByRole("alert").filter({ hasText: "HTTP 503" }); await expect(warning).toBeVisible(); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.workspaceReadRevisions).toEqual([7]); expect(fixture.indicatorRequests).toHaveLength(0); expect(Object.fromEntries(fixture.reads[0]!.query)).toEqual({ instrumentId: "2", timeframe: "5m", from: String(savedSetupRange.from), to: String(savedSetupRange.to) });
  expect((await causeDrawSamples(page)).filter(({ kind }) => kind === "arc")).toEqual([]);
  await expect(page.getByLabel("Сохранённая позиция")).toHaveCount(0); await expectFrozenCauseRaw(page, cause); const reads = fixture.reads.filter(({ query }) => query.has("from")).length;
  fixture.failWorkspaceReads(false); await warning.getByRole("button", { name: "Повторить личные индикаторы", exact: true }).click(); await expect(warning).toHaveCount(0); await expect(page.getByRole("alert")).toContainText("indicator_resource_limit"); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.workspaceReadRevisions).toEqual([7, 7]); const failed = fixture.indicatorRequests.length; expect(failed).toBeGreaterThan(0); expect((await causeDrawSamples(page)).filter(({ kind }) => kind === "arc")).toEqual([]);
  fixture.failIndicators(false); await page.getByRole("button", { name: "Повторить индикаторы", exact: true }).click(); await expect(page.getByLabel("Состояние индикаторов")).toContainText(": готов"); expect(fixture.indicatorRequests).toHaveLength(failed + 2); expect(fixture.workspaceReadRevisions).toEqual([7, 7]);
  await expect.poll(() => renderedRsiRatio(page)).toBeCloseTo(0.41, 2); expect((await causeDrawSamples(page)).filter(({ kind }) => kind === "arc")).toEqual([]); expect(fixture.reads.filter(({ query }) => query.has("from"))).toHaveLength(reads); expect(fixture.indicatorRequests.every(({ instances }) => instances.length === 1 && normal.indicators.some(({ computation }) => JSON.stringify(computation) === JSON.stringify(instances[0])))).toBe(true);
  expect(fixture.writes).toEqual([]); expect(fixture.workspace()).toEqual(normal); expect(await liveSessions(page)).toHaveLength(0); await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toHaveCount(0); expect(fixture.errors).toEqual([]);
});

test("direct chart applies read-only personal RSI parameters, presentation and ratio without hidden computations or gesture/retry/resize PATCH", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page);
  const visible = savedRsi("direct-visible", 17, "#ff00ff"); visible.presentation = { color: "#ff00ff", width: 5, lineStyle: "dashed", overbought: 82, oversold: 18 };
  const hidden = { ...savedRsi("direct-hidden", 42, "#00ff00"), visible: false };
  const hiddenPivot: ChartIndicator = { computation: { instanceId: "direct-hidden-pivot", definitionId: "pivot-high-ray", version: 1, params: { leftMinutes: 19, rightMinutes: 7 } }, visible: false, presentation: { color: "#123456", width: 3, lineStyle: "dotted", overbought: 70, oversold: 30 } };
  const normal = indicatorWorkspace([visible, hidden, hiddenPivot]); normal.rsiPanelRatio = 0.37; normal.pins = [{ instrumentId: 1, color: "#123456" }];
  normal.views[2] = { timeframe: "1h", from: 0, to: 36000, priceRange: { min: 1, max: 2 } };
  const fixture = await chartFixture(page, normal); fixture.failIndicators(true);
  await page.goto(`/chart${directChartSearch()}`); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/);
  await expect(page.getByRole("alert")).toContainText("indicator_resource_limit"); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.workspaceReadRevisions).toEqual([7]); const failedComputations = fixture.indicatorRequests.length; expect(failedComputations).toBeGreaterThan(0); expect(fixture.indicatorRequests.every(({ instances }) => JSON.stringify(instances) === JSON.stringify([visible.computation]))).toBe(true);
  expect(fixture.reads.map(({ query }) => Object.fromEntries(query))).toEqual([{ instrumentId: "2", timeframe: "5m", from: String(directChartRange.from), to: String(directChartRange.to) }, { instrumentId: "2", timeframe: "1m", limit: "1" }]);
  fixture.failIndicators(false); await page.getByRole("button", { name: "Повторить индикаторы", exact: true }).click();
  await expect(page.getByLabel("Состояние индикаторов")).toContainText(": готов"); await expect.poll(() => fixture.indicatorRequests.length).toBe(failedComputations + 1);
  const stroke = plot(page).locator("svg[data-chart-rsi] path"); await expect(stroke).toHaveCount(1); await expect(stroke).toHaveAttribute("stroke", "#ff00ff"); await expect(stroke).toHaveAttribute("stroke-width", "5"); await expect(stroke).toHaveAttribute("stroke-dasharray", "20 15");
  await expect(nativeSeparators(page)).toHaveCount(2); await expect.poll(() => renderedRsiRatio(page)).toBeCloseTo(0.37, 2);
  // The actual native canvas, not the SVG stroke, owns the two saved RSI thresholds.
  const thresholdPixels = () => stroke.evaluate((node) => {
    const root = node.closest("svg")!; const matrix = (node as SVGPathElement).transform.baseVal.consolidate()!.matrix;
    const canvas = root.parentElement!.querySelector("canvas")!; const image = canvas.getContext("2d")!.getImageData(0, 0, canvas.width, canvas.height); const ratio = canvas.height / root.getBoundingClientRect().height;
    return [18, 82, 30, 70].map((level) => {
      const row = Math.round((matrix.d * level + matrix.f) * ratio); let count = 0;
      for (let y = Math.max(0, row - 2); y <= Math.min(canvas.height - 1, row + 2); y += 1) for (let x = 20; x < canvas.width - 20; x += 1) {
        const index = (y * canvas.width + x) * 4; if (image.data[index]! > 150 && image.data[index + 1]! < 80 && image.data[index + 2]! > 150 && image.data[index + 3]! > 200) count += 1;
      }
      return count;
    });
  });
  await expect.poll(async () => (await thresholdPixels())[0]!).toBeGreaterThan(200); const thresholds = await thresholdPixels(); expect(thresholds[1]).toBeGreaterThan(200); expect(thresholds[2]).toBeLessThan(20); expect(thresholds[3]).toBeLessThan(20);
  const reads = fixture.reads.length; const computations = fixture.indicatorRequests.length; const divider = (await nativeSeparators(page).first().boundingBox())!;
  await page.mouse.move(divider.x + 120, divider.y + 4); await page.mouse.down(); await page.mouse.move(divider.x + 120, divider.y - 35, { steps: 6 }); await page.mouse.up();
  await expect.poll(() => renderedRsiRatio(page)).toBeGreaterThan(0.4); await page.waitForTimeout(250); expect(fixture.reads).toHaveLength(reads); expect(fixture.indicatorRequests).toHaveLength(computations);
  const rect = (await plot(page).boundingBox())!; await page.mouse.move(rect.x + 200, rect.y + 80); await page.mouse.down(); await page.mouse.move(rect.x + 500, rect.y + 80, { steps: 6 }); await page.waitForTimeout(250); expect(fixture.reads).toHaveLength(reads); await page.mouse.up();
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await page.mouse.move(rect.x + 400, rect.y + 80); await page.mouse.wheel(0, -50); await page.waitForTimeout(350); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.indicatorRequests.every(({ instances, scope, authenticated }) => JSON.stringify(instances) === JSON.stringify([visible.computation]) && scope.instrumentId === 2 && scope.timeframe === "5m" && authenticated)).toBe(true);
  expect(fixture.reads.filter(({ query }) => query.has("from")).every(({ query, authenticated }) => query.get("instrumentId") === "2" && query.get("timeframe") === "5m" && authenticated)).toBe(true);
  expect(fixture.writes).toEqual([]); expect(fixture.workspace()).toEqual(normal); expect(fixture.workspaceReadRevisions).toEqual([7]); expect(await liveSessions(page)).toHaveLength(0); await expect(page.getByLabel("Состояние live-потока")).toHaveText("Live: отключён для контекста"); expect(new URL(page.url()).search).toBe(directChartSearch()); expect(fixture.errors).toEqual([]);
});

test("direct chart workspace-settings failure leaves exact candles available and explicit retry restores personal indicators without PATCH", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page);
  const initial = indicatorWorkspace([savedRsi("retry-personal", 31)]); initial.rsiPanelRatio = 0.41;
  const fixture = await chartFixture(page, initial); fixture.failWorkspaceReads(true);
  await page.goto(`/chart${directChartSearch()}`); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  const warning = page.getByRole("alert").filter({ hasText: "HTTP 503" }); await expect(warning).toBeVisible(); const retry = warning.getByRole("button", { name: /Повторить/ }); await expect(retry).toBeEnabled();
  expect(fixture.workspaceReadRevisions).toEqual([7]); expect(fixture.indicatorRequests).toHaveLength(0); await expect(plot(page).locator("svg[data-chart-rsi]")).toHaveCount(0);
  expect(fixture.reads.map(({ query }) => Object.fromEntries(query))).toEqual([{ instrumentId: "2", timeframe: "5m", from: String(directChartRange.from), to: String(directChartRange.to) }]);
  const rect = (await plot(page).boundingBox())!; await page.mouse.move(rect.x + 200, rect.y + 100); await expect(page.getByLabel("Свеча под курсором")).not.toBeEmpty();
  await page.waitForTimeout(150); expect(fixture.workspaceReadRevisions).toEqual([7]); expect(fixture.writes).toHaveLength(0);
  fixture.failWorkspaceReads(false); await retry.click(); await expect(warning).toHaveCount(0); await expect(page.getByLabel("Состояние индикаторов")).toContainText(": готов");
  expect(fixture.workspaceReadRevisions).toEqual([7, 7]); expect(fixture.indicatorRequests).toHaveLength(1); expect(fixture.indicatorRequests[0]).toMatchObject({ scope: { instrumentId: 2, timeframe: "5m", ...directChartRange }, instances: [initial.indicators[0]!.computation], authenticated: true });
  await expect(plot(page).locator("svg[data-chart-rsi] path")).toHaveCount(1); await expect.poll(() => renderedRsiRatio(page)).toBeCloseTo(0.41, 2);
  expect(fixture.reads.filter(({ query }) => query.has("from"))).toHaveLength(1); expect(fixture.writes).toHaveLength(0); expect(fixture.workspace()).toEqual(initial); expect(await liveSessions(page)).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

for (const buckets of [1, 20]) test(`direct chart explicitly accepts ${buckets} buckets once and ordinary workspace restores exact view, pins, indicators and ratio`, async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page);
  const initial = indicatorWorkspace([savedRsi("keep-rsi", 14)]); initial.rsiPanelRatio = 0.37; initial.pins = [{ instrumentId: 1, color: "#cc3366" }, { instrumentId: 2, color: "#123456" }];
  initial.views[1] = { timeframe: "1m", from: 1_796_028_000, to: 1_796_040_000, priceRange: { min: 90, max: 150 } }; initial.views[3] = { timeframe: "1h", from: null, to: null, priceRange: null };
  const fixture = await chartFixture(page, initial); const from = directChartRange.from; const to = from + buckets * 300; const search = directChartSearch({ to: String(to) });
  const traffic = () => fixture.apiRequests.filter(({ path }) => path === "/v1/chart/workspace");
  await page.goto(`/chart${search}`); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  const button = page.getByRole("button", { name: "Принять в рабочее место" }); await expect(button).toBeEnabled(); await expect(page.getByLabel("Состояние индикаторов")).toContainText("RSI: готов");
  expect(traffic()).toEqual([passiveWorkspaceRead]); expect(fixture.workspaceReadRevisions).toEqual([7]); expect(fixture.indicatorRequests).toHaveLength(1);
  // Simulate another tab after the passive snapshot. Acceptance must read its fresh revision.
  fixture.replaceWorkspace({ ...initial, revision: 11 });
  const release = fixture.holdNextWrite(); await button.click(); await expect.poll(() => fixture.writes.length).toBe(1); await expect(button).toBeDisabled(); await expect(page.getByRole("status", { name: "Принятие вида" })).toContainText("Чтение актуальной версии");
  await button.dispatchEvent("click"); expect(fixture.writes).toHaveLength(1);
  const operation = { kind: "acceptView", instrumentId: 2, view: { timeframe: "5m", from, to, priceRange: null } };
  expect(fixture.writes).toEqual([{ revision: 11, operation }]); expect(traffic().map(({ method }) => method)).toEqual(["GET", "GET", "PATCH"]); expect(fixture.workspaceReadRevisions).toEqual([7, 11]); expect(traffic().every(({ authenticated }) => authenticated)).toBe(true);
  release(); await expect(page.getByRole("status", { name: "Принятие вида" })).toContainText("Вид принят в рабочее место"); await expect(button).toBeDisabled(); expect(new URL(page.url()).search).toBe(search);
  expect(fixture.workspace()).toEqual({ ...initial, revision: 12, selectedInstrumentId: 2, views: { ...initial.views, 2: operation.view } });
  expect(fixture.indicatorRequests).toHaveLength(1); expect(await liveSessions(page)).toHaveLength(0); await expect(page.getByLabel("Состояние live-потока")).toHaveText("Live: отключён для контекста");
  const reads = fixture.reads.length; await page.getByRole("link", { name: "Обычное рабочее место" }).click(); await expect(page).toHaveURL(/\/chart$/); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect(page.getByLabel("Таймфрейм", { exact: true })).toHaveValue("5m"); await expect.poll(() => fixture.reads.length).toBeGreaterThan(reads);
  await expect.poll(() => fixture.indicatorRequests.length).toBe(2); expect(fixture.indicatorRequests.every(({ instances }) => JSON.stringify(instances) === JSON.stringify(initial.indicators.map(({ computation }) => computation)))).toBe(true); expect(fixture.indicatorRequests.at(-1)!.scope).toMatchObject({ instrumentId: 2, timeframe: "5m", from, to });
  await expect(page.getByLabel("Состояние индикаторов")).toContainText("готов"); await page.waitForTimeout(250); // Catch any debounced native-layout drift/PATCH, not just the first painted frame.
  // Ordinary personal indicators read one saved raw close as metadata only; it must not replace the exact viewport.
  expect(fixture.reads.slice(reads).map(({ query }) => Object.fromEntries(query))).toEqual([{ instrumentId: "2", timeframe: "5m", from: String(from), to: String(to) }, { instrumentId: "2", timeframe: "1m", limit: "1" }]); expect(fixture.reads.slice(reads).every(({ authenticated }) => authenticated)).toBe(true);
  await expect(page.getByLabel("Состояние индикаторов")).toContainText("готов"); await expect(nativeSeparators(page)).toHaveCount(2); await expect.poll(() => renderedRsiRatio(page)).toBeCloseTo(0.37, 2);
  await expect(page.getByLabel("Цвет флажка BTCUSDT").locator("svg")).toHaveAttribute("fill", "#cc3366"); await expect(page.getByLabel("Цвет флажка ETHUSDT").locator("svg")).toHaveAttribute("fill", "#123456"); await expect(page.getByRole("button", { name: "Открыть ETHUSDT, other" })).toHaveAttribute("aria-current", "true");
  expect(fixture.writes).toEqual([{ revision: 11, operation }]); expect(fixture.workspace().views[1]).toEqual(initial.views[1]); expect(fixture.workspace().views[3]).toEqual(initial.views[3]); expect(fixture.workspace().indicators).toEqual(initial.indicators); expect(fixture.workspace().rsiPanelRatio).toBe(initial.rsiPanelRatio); expect(fixture.errors).toEqual([]);
});

test("direct chart acceptance conflict waits for an explicit retry and fresh revision without rewriting passive personal settings", async ({ page }) => {
  await installLiveFixture(page); const initial = indicatorWorkspace([savedRsi("kept-rsi", 14)]); initial.pins = [{ instrumentId: 1, color: "#123456" }];
  const fixture = await chartFixture(page, initial); const traffic = () => fixture.apiRequests.filter(({ path }) => path === "/v1/chart/workspace");
  await page.goto(`/chart${directChartSearch()}`); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(page.getByLabel("Состояние индикаторов")).toContainText("готов"); expect(traffic()).toEqual([passiveWorkspaceRead]);
  const authoritative: ChartWorkspace = { ...initial, revision: 19, pins: [{ instrumentId: 1, color: "#abcdef" }], indicators: [savedRsi("kept-rsi", 50)], rsiPanelRatio: 0.42, views: { 1: { timeframe: "1h", from: null, to: null, priceRange: null } } };
  fixture.conflictWrite(authoritative); const button = page.getByRole("button", { name: "Принять в рабочее место" }); await button.click(); await expect(page.getByRole("alert")).toContainText("409"); await expect(button).toBeEnabled();
  expect(fixture.workspace()).toEqual(authoritative); expect(traffic().map(({ method }) => method)).toEqual(["GET", "GET", "PATCH"]); await page.waitForTimeout(200); expect(traffic()).toHaveLength(3); expect(fixture.writes).toHaveLength(1);
  await button.click(); await expect(page.getByRole("status", { name: "Принятие вида" })).toContainText("Вид принят в рабочее место"); await expect(button).toBeDisabled();
  const operation = { kind: "acceptView", instrumentId: 2, view: { timeframe: "5m", ...directChartRange, priceRange: null } };
  expect(fixture.writes).toEqual([{ revision: 7, operation }, { revision: 19, operation }]); expect(traffic().map(({ method }) => method)).toEqual(["GET", "GET", "PATCH", "GET", "PATCH"]); expect(fixture.workspaceReadRevisions).toEqual([7, 7, 19]); expect(traffic().every(({ authenticated }) => authenticated)).toBe(true);
  expect(fixture.workspace()).toEqual({ ...authoritative, revision: 20, selectedInstrumentId: 2, views: { ...authoritative.views, 2: operation.view } }); expect(new URL(page.url()).search).toBe(directChartSearch());
  expect(fixture.indicatorRequests).toHaveLength(1); expect(fixture.indicatorRequests[0]!.instances).toEqual(initial.indicators.map(({ computation }) => computation)); expect(await liveSessions(page)).toHaveLength(0); await expect(page.getByRole("button", { name: "Индикаторы", exact: true })).toHaveCount(0); expect(fixture.errors).toEqual([]);
});

test("direct chart reads exact authorized context, ignores hidden personal instances and remounts each range on Back/Forward", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page);
  const fixture = await chartFixture(page, indicatorWorkspace([{ ...savedRsi("must-not-load-hidden", 14), visible: false }]));
  await page.goto(`/chart${directChartSearch()}`);
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.reads).toHaveLength(1); expect(Object.fromEntries(fixture.reads[0]!.query)).toEqual({ instrumentId: "2", timeframe: "5m", from: String(directChartRange.from), to: String(directChartRange.to) });
  expect(fixture.reads[0]!.authenticated).toBe(true);
  // Dev StrictMode may abort/replay the catalog effect; every attempted read must stay authorized.
  const catalogReads = fixture.apiRequests.filter(({ path }) => path === "/v1/instruments");
  expect(catalogReads.length).toBeGreaterThan(0); expect(catalogReads.every((request) => request.method === "GET" && request.authenticated)).toBe(true);
  await expect(page.getByLabel("Окно прямой ссылки")).toContainText(`[${directChartRange.from}, ${directChartRange.to})`);
  await expect(page.getByLabel("Состояние live-потока")).toHaveText("Live: отключён для контекста"); expect(await liveSessions(page)).toHaveLength(0);
  await expect(page.getByRole("button", { name: "Индикаторы", exact: true })).toHaveCount(0); await expect(page.getByRole("complementary", { name: "Закреплённые инструменты" })).toHaveCount(0);
  const from = directChartRange.from + 300; const to = directChartRange.to + 300;
  await navigateChartContext(page, directChartSearch({ from: String(from) }));
  await expect.poll(() => fixture.reads.at(-1)?.query.get("from")).toBe(String(from)); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.reads.at(-1)!.query.get("to")).toBe(String(directChartRange.to));
  await navigateChartContext(page, directChartSearch({ from: String(from), to: String(to) }));
  await expect.poll(() => fixture.reads.at(-1)?.query.get("to")).toBe(String(to)); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  const beforeBack = fixture.reads.length; await page.goBack();
  await expect.poll(() => fixture.reads.length).toBeGreaterThan(beforeBack); expect(fixture.reads.at(-1)!.query.get("from")).toBe(String(from)); expect(fixture.reads.at(-1)!.query.get("to")).toBe(String(directChartRange.to));
  await expect(page.getByLabel("Окно прямой ссылки")).toContainText(`[${from}, ${directChartRange.to})`);
  const beforeForward = fixture.reads.length; await page.goForward();
  await expect.poll(() => fixture.reads.length).toBeGreaterThan(beforeForward); expect(fixture.reads.at(-1)!.query.get("from")).toBe(String(from)); expect(fixture.reads.at(-1)!.query.get("to")).toBe(String(to));
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect.poll(() => fixture.workspaceReadRevisions.length).toBe(5); expect(nonCandleChartRequests(fixture.apiRequests)).toEqual(Array.from({ length: 5 }, () => passiveWorkspaceRead)); expect(fixture.indicatorRequests).toHaveLength(0); expect(fixture.writes).toHaveLength(0); expect(await liveSessions(page)).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("direct chart preserves an exact one-bucket window without navigation padding", async ({ page }) => {
  await installLiveFixture(page); const fixture = await chartFixture(page); const to = directChartRange.from + 300;
  await page.goto(`/chart${directChartSearch({ to: String(to) })}`);
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.reads).toHaveLength(1); expect(Object.fromEntries(fixture.reads[0]!.query)).toEqual({ instrumentId: "2", timeframe: "5m", from: String(directChartRange.from), to: String(to) });
  await expect(page.getByLabel("Окно прямой ссылки")).toContainText(`[${directChartRange.from}, ${to})`);
  const rect = (await plot(page).boundingBox())!; await page.mouse.move(rect.x + 150, rect.y + 100); await expect(page.getByLabel("Свеча под курсором")).not.toBeEmpty();
  await expect.poll(() => fixture.workspaceReadRevisions.length).toBe(1); expect(nonCandleChartRequests(fixture.apiRequests)).toEqual([passiveWorkspaceRead]); expect(fixture.writes).toHaveLength(0); expect(await liveSessions(page)).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("direct chart invalid partial/duplicate/unaligned/oversize links and missing catalog ID never open the current instrument", async ({ page }) => {
  await installLiveFixture(page); const fixture = await chartFixture(page);
  const invalid = ["?instrumentId=2", `${directChartSearch()}&from=${directChartRange.from}`, directChartSearch({ from: String(directChartRange.from + 1) }),
    directChartSearch({ to: String(directChartRange.from + 1001 * 300) }), directChartSearch({ tf: "1w", from: "345600", to: String(345600 + 262 * 604800) })];
  for (const search of invalid) {
    await page.goto(`/chart${search}`); await expect(page.getByRole("alert")).toBeVisible(); await expect(plot(page)).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toHaveCount(0);
  }
  expect(fixture.apiRequests.filter(({ path }) => path === "/v1/instruments")).toHaveLength(0);
  await page.goto(`/chart${directChartSearch({ instrumentId: "999" })}`); await expect(page.getByRole("alert")).toContainText("ID 999 отсутствует"); await expect(plot(page)).toHaveCount(0);
  expect(fixture.reads).toHaveLength(0); expect(nonCandleChartRequests(fixture.apiRequests)).toEqual([]); expect(fixture.writes).toHaveLength(0); expect(fixture.indicatorRequests).toHaveLength(0); expect(await liveSessions(page)).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("direct chart rejects duplicate/corrupt catalog identities and retries an unavailable catalog without fallback", async ({ page }) => {
  await installLiveFixture(page); const fixture = await chartFixture(page);
  const instrument = { id: 2, symbol: "ETHUSDT", exchange: "other", category: "linear", status: "Trading" };
  let response: { status: number; json: unknown } = { status: 200, json: { instruments: [instrument, instrument] } };
  await page.route("**/v1/instruments", (route) => route.fulfill(response));
  await page.goto(`/chart${directChartSearch()}`); await expect(page.getByRole("alert")).toContainText("Некорректный каталог"); await expect(plot(page)).toHaveCount(0);
  response = { status: 200, json: { instruments: null } }; await page.goto(`/chart${directChartSearch()}`); await expect(page.getByRole("alert")).toContainText("Некорректный каталог"); await expect(plot(page)).toHaveCount(0);
  response = { status: 503, json: {} }; await page.goto(`/chart${directChartSearch()}`); await expect(page.getByRole("alert")).toContainText("HTTP 503"); await expect(plot(page)).toHaveCount(0); expect(fixture.reads).toHaveLength(0);
  response = { status: 200, json: { instruments: [instrument] } }; await page.getByRole("button", { name: "Повторить каталог" }).click();
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.reads).toHaveLength(1); expect(fixture.reads[0]!.query.get("from")).toBe(String(directChartRange.from)); expect(fixture.reads[0]!.query.get("to")).toBe(String(directChartRange.to));
  await expect.poll(() => fixture.workspaceReadRevisions.length).toBe(1); expect(nonCandleChartRequests(fixture.apiRequests)).toEqual([passiveWorkspaceRead]); expect(fixture.writes).toHaveLength(0); expect(await liveSessions(page)).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("direct chart Back/Forward restores ordinary workspace and the exact fixed direct context without mutating workspace", async ({ page }) => {
  await installLiveFixture(page); const normal = indicatorWorkspace([savedRsi("ordinary-rsi", 14)]); normal.pins = [{ instrumentId: 1, color: "#123456" }];
  normal.views[1] = { timeframe: "1m", from: 1_796_028_000, to: 1_796_040_000, priceRange: { min: 90, max: 150 } };
  const fixture = await chartFixture(page, normal, undefined, true);
  await page.goto("/chart"); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 1m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect.poll(async () => (await liveSessions(page)).length).toBe(1);
  const beforeDirect = fixture.apiRequests.length; await navigateChartContext(page, directChartSearch());
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(page.getByLabel("Состояние индикаторов")).toContainText("RSI: готов");
  expect(nonCandleChartRequests(fixture.apiRequests.slice(beforeDirect))).toEqual([passiveWorkspaceRead, { path: "/v1/chart/indicator-requests", method: "POST", authenticated: true }]); expect((await liveSessions(page)).every((session) => session.closed)).toBe(true);
  await page.goBack(); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 1m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(page.getByRole("button", { name: "Индикаторы", exact: true })).toBeVisible();
  expect(fixture.workspace()).toEqual(normal); expect(fixture.writes).toHaveLength(0);
  const beforeForward = fixture.apiRequests.length; await page.goForward();
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(page.getByLabel("Состояние индикаторов")).toContainText("RSI: готов");
  await expect(page.getByLabel("Окно прямой ссылки")).toContainText(`[${directChartRange.from}, ${directChartRange.to})`);
  const directRead = fixture.reads.filter(({ query }) => query.has("from")).at(-1)!;
  expect(directRead.query.get("from")).toBe(String(directChartRange.from)); expect(directRead.query.get("to")).toBe(String(directChartRange.to));
  expect(nonCandleChartRequests(fixture.apiRequests.slice(beforeForward))).toEqual([passiveWorkspaceRead, { path: "/v1/chart/indicator-requests", method: "POST", authenticated: true }]); expect(fixture.workspace()).toEqual(normal); expect(fixture.writes).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("saved setup and direct chart Back/Forward isolate fresh personal snapshots from ordinary workspace", async ({ page }) => {
  await installLiveFixture(page); const setup = indicatorWorkspace([savedRsi("setup-only", 31, "#ff00ff")]); setup.rsiPanelRatio = 0.41; setup.pins = [{ instrumentId: 1, color: "#123456" }];
  setup.views[1] = { timeframe: "1m", from: 1_796_028_000, to: 1_796_040_000, priceRange: { min: 90, max: 150 } };
  const fixture = await chartFixture(page, setup, undefined, true); await setupContextFixture(page);
  const personal = async (count: number, snapshot: ChartWorkspace) => {
    await expect(page.getByLabel("Состояние индикаторов")).toContainText(": готов"); await expect.poll(() => fixture.indicatorRequests.length).toBe(count);
    expect(fixture.indicatorRequests.at(-1)!.instances).toEqual(snapshot.indicators.map(({ computation }) => computation));
    await expect(plot(page).locator("svg[data-chart-rsi] path")).toHaveAttribute("stroke", snapshot.indicators[0]!.presentation.color); await expect.poll(() => renderedRsiRatio(page)).toBeCloseTo(snapshot.rsiPanelRatio, 2);
  };
  const beforeInitial = fixture.workspaceReadRevisions.length;
  await page.goto("/chart?setupId=41"); await personal(1, setup); expect(fixture.workspaceReadRevisions.slice(beforeInitial)).toEqual([7]); await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toHaveCount(0);
  const direct = { ...setup, revision: 13, indicators: [savedRsi("direct-only", 23)], rsiPanelRatio: 0.33 }; fixture.replaceWorkspace(direct);
  const beforeDirect = fixture.workspaceReadRevisions.length;
  await navigateChartContext(page, directChartSearch()); await personal(2, direct); expect(fixture.workspaceReadRevisions.slice(beforeDirect)).toEqual([13]); await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toBeEnabled();
  const backSetup = { ...setup, revision: 19, indicators: [savedRsi("setup-reloaded", 43, "#ff00ff")], rsiPanelRatio: 0.39 }; fixture.replaceWorkspace(backSetup);
  const beforeBack = fixture.workspaceReadRevisions.length;
  await page.goBack(); await expect(page.getByRole("heading", { name: "Сохранённый сетап #41" })).toBeVisible(); await personal(3, backSetup); expect(fixture.workspaceReadRevisions.slice(beforeBack)).toEqual([19]);
  const ordinary = { ...setup, revision: 23, indicators: [savedRsi("ordinary-only", 29, "#ffff00")], rsiPanelRatio: 0.25 }; fixture.replaceWorkspace(ordinary);
  const beforeOrdinary = fixture.workspaceReadRevisions.length;
  await page.getByRole("link", { name: "Обычное рабочее место" }).click(); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 1m$/); await personal(4, ordinary); await expect(page.getByLabel("Цвет флажка BTCUSDT").locator("svg")).toHaveAttribute("fill", "#123456"); expect(fixture.workspace()).toEqual(ordinary);
  // Ordinary workspace owns its existing refresh/StrictMode lifecycle, not the one-read contextual contract.
  expect(fixture.workspaceReadRevisions.slice(beforeOrdinary).every((revision) => revision === 23)).toBe(true);
  const returned = { ...setup, revision: 29, indicators: [savedRsi("setup-returned", 53, "#aa77bb")], rsiPanelRatio: 0.37 }; fixture.replaceWorkspace(returned);
  const beforeReturn = fixture.workspaceReadRevisions.length;
  await page.goBack(); await expect(page.getByRole("heading", { name: "Сохранённый сетап #41" })).toBeVisible(); await personal(5, returned); expect((await liveSessions(page)).every(({ closed }) => closed)).toBe(true);
   expect(fixture.workspaceReadRevisions.slice(beforeReturn)).toEqual([29]); expect(fixture.indicatorRequests.at(-1)!.scope).toMatchObject({ instrumentId: 2, timeframe: "5m", ...savedSetupRange });
   expect(fixture.indicatorRequests.slice(0, 3).every(({ scope }, index) => scope.instrumentId === 2 && scope.timeframe === "5m" && scope.from === (index === 1 ? directChartRange : savedSetupRange).from && scope.to === (index === 1 ? directChartRange : savedSetupRange).to)).toBe(true);
  const beforeForward = fixture.workspaceReadRevisions.length;
  await page.goForward(); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 1m$/); await personal(6, returned);
  expect(fixture.workspaceReadRevisions.slice(beforeForward).every((revision) => revision === 29)).toBe(true); await expect(page).toHaveURL(/\/chart$/); await expect(page.getByRole("button", { name: "Открыть BTCUSDT, bybit" })).toHaveAttribute("aria-current", "true"); await expect(page.getByLabel("Цвет флажка BTCUSDT").locator("svg")).toHaveAttribute("fill", "#123456"); expect(fixture.writes).toHaveLength(0); expect(fixture.workspace()).toEqual(returned); expect(fixture.errors).toEqual([]);
});

test("saved setup history chart action opens saved entry and Back/Forward restores ordinary workspace without PATCH or live-follow", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page);
  const normal = indicatorWorkspace([savedRsi("ordinary-rsi", 14)]); normal.pins = [{ instrumentId: 1, color: "#123456" }];
  normal.views[1] = { timeframe: "1m", from: 1_796_028_000, to: 1_796_040_000, priceRange: { min: 90, max: 150 } };
  const fixture = await chartFixture(page, normal, undefined, true); const context = await setupContextFixture(page);
  await page.goto("/chart"); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 1m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect.poll(async () => (await liveSessions(page)).length).toBe(1); expect(fixture.writes).toHaveLength(0);
  await page.getByRole("link", { name: "Сетапы", exact: true }).click();
  const history = page.getByRole("region", { name: "История сохранённых сетапов" }); await expect(history.getByRole("button", { name: "Подробности ETHUSDT" })).toBeVisible();
  await expect.poll(() => context.mutations.includes("/v1/setups/analytics")).toBe(true);
  const calculations = fixture.indicatorRequests.length; const mutationCount = context.mutations.length; const workspaceReads = fixture.workspaceReadRevisions.length;
  await history.getByRole("link", { name: "График ETHUSDT", exact: true }).click();
  await expect(page).toHaveURL(/\/chart\?setupId=41$/); await expect(page.getByRole("heading", { name: "Сохранённый сетап #41" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Принять в рабочее место" })).toHaveCount(0);
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(page.getByLabel("Состояние индикаторов")).toContainText(": готов");
  const saved = chartSetupContextFixture(); if (saved.view.status !== "available") throw new Error("fixture");
  const savedRead = fixture.reads.filter(({ query }) => query.has("from")).at(-1)!;
  expect(savedRead.query.get("instrumentId")).toBe("2"); expect(savedRead.query.get("from")).toBe(String(savedSetupRange.from)); expect(savedRead.query.get("to")).toBe(String(savedSetupRange.to));
  await expect(page.getByLabel("Состояние live-потока")).toHaveText("Live: отключён для контекста"); expect((await liveSessions(page)).every((session) => session.closed)).toBe(true);
  await page.getByText("Сохранённая рекомендация: сохранено", { exact: true }).click(); await expect(page.getByLabel("Сохранённая рекомендация", { exact: true })).toContainText('"tpPct": 14');
  await expect(page.getByLabel("Момент открытия графика")).toContainText("Вход по сохранённому исходу");
  await expect(page.getByLabel("Сохранённая позиция")).toHaveCount(0); await expect(page.getByLabel("Статус сохранённых причин")).toHaveCount(0);
  const candleReads = fixture.reads.length;
  await page.evaluate(() => (window as unknown as { __chartLiveFixture: BrowserLiveFixture }).__chartLiveFixture.sessions[0]!.send("candle", { instrumentId: 1, timeframe: "1m", candle: {} })); await page.waitForTimeout(150);
  expect(fixture.reads).toHaveLength(candleReads); expect(fixture.indicatorRequests).toHaveLength(calculations + 1); expect(fixture.workspaceReadRevisions).toHaveLength(workspaceReads + 1); expect(fixture.indicatorRequests.at(-1)).toMatchObject({ scope: { instrumentId: 2, timeframe: "5m", ...savedSetupRange }, instances: normal.indicators.map(({ computation }) => computation), authenticated: true }); expect(context.mutations.slice(mutationCount)).toEqual(["/v1/chart/indicator-requests"]); expect(fixture.writes).toHaveLength(0); expect(fixture.workspace()).toEqual(normal);
  await page.screenshot({ path: test.info().outputPath("saved-setup-context.png") });
  await page.goBack(); await expect(history).toBeVisible(); await page.goBack(); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 1m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.workspace()).toEqual(normal); expect(fixture.writes).toHaveLength(0);
  await page.goForward(); await expect(history).toBeVisible(); await page.goForward(); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(page.getByLabel("Состояние live-потока")).toHaveText("Live: отключён для контекста");
  expect(context.reads.every((read) => read.authenticated)).toBe(true); expect(fixture.writes).toHaveLength(0); expect(fixture.errors).toEqual([]);
});

test("saved setup opens with observed LONG, empty and unavailable causes without forcing position or cause rendering", async ({ page }) => {
  await chartFixture(page); await setupContextFixture(page);
  await page.route("**/v1/chart/setup-context/43", async (route) => {
    const context = chartSetupContextFixture(43); context.recommendation = { status: "available", value: { direction: "long" } };
    context.outcome = { status: "available", value: { status: "unclosed", entryTimeUnix: 1_796_025_217, entryPrice: 100, gateThreshold: null, tpPrice: 114, slPrice: 96, closeTimeUnix: null, closePrice: null, riskReturn: null, evaluatedAtUnix: 1_796_026_000, observedThroughUnix: 1_796_026_117, isFinal: false } };
    if (context.causes.status !== "available" || !Array.isArray(context.causes.value) || typeof context.causes.value[0] !== "object" || context.causes.value[0] === null || Array.isArray(context.causes.value[0])) throw new Error("fixture");
    context.causes = { status: "available", value: [{ ...context.causes.value[0], end: { at: 1_796_024_700, price: "108.25" } }] };
    await route.fulfill({ json: context });
  });
  await page.route("**/v1/chart/setup-context/44", async (route) => {
    const context = chartSetupContextFixture(44); context.outcome = { status: "available", value: { status: "no_data", entryTimeUnix: null, entryPrice: null, gateThreshold: null, tpPrice: null, slPrice: null, closeTimeUnix: null, closePrice: null, riskReturn: null, evaluatedAtUnix: 1_796_026_000, observedThroughUnix: 1_796_026_117, isFinal: false } };
    context.causes = { status: "available", value: [] };
    await route.fulfill({ json: context });
  });
  await page.route("**/v1/chart/setup-context/45", async (route) => { const context = chartSetupContextFixture(45); context.causes = { status: "unavailable", reason: "not_saved" }; await route.fulfill({ json: context }); });
  await page.goto("/chart?setupId=43"); await expect(plot(page)).toBeVisible(); await expect(page.getByLabel("Момент открытия графика")).toContainText("Вход по сохранённому исходу"); await expect(page.getByLabel("Сохранённая позиция")).toHaveCount(0); await expect(page.getByLabel("Статус сохранённых причин")).toHaveCount(0);
  await page.goto("/chart?setupId=44"); await expect(plot(page)).toBeVisible(); await expect(page.getByLabel("Момент открытия графика")).toContainText("Время сигнала: вход не сохранён"); await expect(page.getByLabel("Сохранённая позиция")).toHaveCount(0); await expect(page.getByLabel("Статус сохранённых причин")).toHaveCount(0);
  await page.goto("/chart?setupId=45"); await expect(plot(page)).toBeVisible(); await page.getByText("Сохранённые причины: недоступно", { exact: true }).click(); await expect(page.getByText("not_saved", { exact: true })).toBeVisible();
});

test("saved setup without frozen view uses saved entry, while 404 and invalid query never open another instrument", async ({ page }) => {
  const fixture = await chartFixture(page); const context = await setupContextFixture(page);
  await page.goto("/chart?setupId=42&instrumentId=1&tf=1m&from=0&to=60"); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 1m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect(page.getByLabel("Момент открытия графика")).toContainText("Вход по сохранённому исходу"); expect(fixture.writes).toHaveLength(0);
  await page.goto("/chart?setupId=404"); await expect(page.getByRole("alert")).toContainText("HTTP 404"); await expect(plot(page)).toHaveCount(0);
  const count = context.reads.length; await page.goto("/chart?setupId=01&instrumentId=1"); await expect(page.getByRole("alert")).toContainText("Некорректный setupId"); await expect(plot(page)).toHaveCount(0); expect(context.reads).toHaveLength(count);
  expect(fixture.workspaceReadRevisions).toEqual([0]); expect(fixture.indicatorRequests).toHaveLength(0); const before = fixture.reads.length;
  await page.goto("/chart?setupId=41&instrumentId=1&tf=bad&from=no&to=0"); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 5m$/); await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.reads.slice(before).every((read) => read.query.get("instrumentId") === "2" && read.query.get("timeframe") === "5m" && read.query.has("from"))).toBe(true);
  await expect.poll(() => fixture.workspaceReadRevisions.length).toBe(2); expect(fixture.writes).toHaveLength(0); expect(fixture.indicatorRequests).toHaveLength(0); expect(context.mutations).toHaveLength(0); expect(fixture.errors).toEqual([]);
});
async function installLiveFixture(page: Page) {
  // Only the live fetch is a controllable browser ReadableStream; SSE decoding,
  // aborts, real Lightweight Charts drawing and all other HTTP fixtures stay real.
  await page.addInitScript(() => {
    const fetch = window.fetch.bind(window); const sessions: BrowserLiveSession[] = [];
    (window as unknown as { __chartLiveFixture: BrowserLiveFixture }).__chartLiveFixture = { sessions };
    window.fetch = async (input, init) => {
      const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, location.href);
      if (url.pathname !== "/v1/chart/live") return fetch(input, init);
      if (sessions.length >= 16) throw new Error("Unbounded live fixture subscriptions");
      let output: ReadableStreamDefaultController<Uint8Array> | undefined;
      const signal = init?.signal;
      const session: BrowserLiveSession = { instrumentId: Number(url.searchParams.get("instrumentId")), timeframe: url.searchParams.get("timeframe")!, closed: false,
        authenticated: new Headers(init?.headers).get("x-platform-request") === "1", credentials: init?.credentials,
        send: (event, value) => { if (!session.closed) output?.enqueue(new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(value)}\n\n`)); },
        close: () => { if (!session.closed) { session.closed = true; output?.close(); output = undefined; signal?.removeEventListener("abort", abort); } } };
      const abort = () => session.close();
      const stream = new ReadableStream<Uint8Array>({ start(controller) { output = controller; }, cancel() { session.closed = true; output = undefined; signal?.removeEventListener("abort", abort); } });
      signal?.addEventListener("abort", abort, { once: true }); sessions.push(session);
      return new Response(stream, { headers: { "content-type": "text/event-stream" } });
    };
  });
}
const liveSessions = (page: Page) => page.evaluate(() => (window as unknown as { __chartLiveFixture: BrowserLiveFixture }).__chartLiveFixture.sessions.map(({ instrumentId, timeframe, closed, authenticated, credentials }) => ({ instrumentId, timeframe, closed, authenticated, credentials })));
async function liveSend(page: Page, event: string, value: unknown) {
  await page.evaluate(({ event, value }) => (window as unknown as { __chartLiveFixture: BrowserLiveFixture }).__chartLiveFixture.sessions.at(-1)!.send(event, value), { event, value });
}

for (const tf of ["1m", "5m", "1h", "1w", "1M"] as const) test(`live ${tf}: source replacement, close fence, next candle, past viewport, reconnect and keep-alive cleanup`, async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); await installLiveFixture(page);
  const workspace = indicatorWorkspace([savedRsi("live-rsi", 14)]); workspace.views[1] = { timeframe: tf, from: null, to: null, priceRange: null };
  const fixture = await chartFixture(page, workspace, undefined, true); const at = latestAnchor(tf);
  const ctx = { instrumentId: 1, timeframe: tf };
  const candle = (patch: Partial<ChartLiveCandle> = {}): ChartLiveCandle => ({ openAt: at, closeAt: shift(at, tf, 1), open: "100", high: "150", low: "90", close: "107", volume: "8", turnover: "856", confirmed: false, complete: false, ...patch });
  const status = page.getByLabel("Состояние live-потока");
  await page.goto("/chart"); await expect.poll(async () => (await liveSessions(page)).length).toBe(1);
  expect((await liveSessions(page))[0]).toMatchObject({ authenticated: true, credentials: "same-origin", timeframe: tf });
  await liveSend(page, "snapshot", { ...ctx, closedThrough: at, candles: [] });
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(status).toHaveText("Live");
  const reads = fixture.reads.length; const computations = fixture.indicatorRequests.length;
  const hover = async (openAt: number, volume: string, close: string, preliminary: boolean) => {
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    // The earliest page owns the RSI path origin; increments and coverage pages start later.
    const origin = Math.min(...fixture.indicatorRequests.map(({ scope }) => scope.from));
    const x = await plot(page).locator("svg[data-chart-rsi] path").first().evaluate((node, logical) => {
      const matrix = (node as SVGPathElement).transform.baseVal.consolidate()!.matrix; return node.closest("svg")!.getBoundingClientRect().x + matrix.a * logical + matrix.e;
    }, distance(origin, openAt, tf));
    const bounds = (await plot(page).boundingBox())!; await page.mouse.move(x - 2, bounds.y + 120); await page.mouse.move(x, bounds.y + 120);
    await expect(page.getByLabel("Свеча под курсором")).toContainText(`Объём ${volume}`); await expect(page.getByLabel("Свеча под курсором")).toContainText(`C ${close}`);
    if (preliminary) await expect(page.getByLabel("Свеча под курсором")).toContainText("Предварительная свеча"); else await expect(page.getByLabel("Свеча под курсором")).not.toContainText("Предварительная свеча");
  };
  await liveSend(page, "candle", { ...ctx, candle: candle() }); await hover(at, "8", "107", true);
  await liveSend(page, "candle", { ...ctx, candle: candle({ close: "109", volume: "11" }) }); await hover(at, "11", "109", true);
  const closed = candle({ confirmed: true, complete: true, close: "108", volume: "12" });
  // A live close only proposes the horizon: one saved-history read confirms it, then exactly one
  // knowledge increment (whole buckets through the open one) extends the due RSI layer.
  fixture.savedClosesTo(closed.closeAt);
  await liveSend(page, "candle", { ...ctx, candle: closed }); await hover(at, "12", "108", false);
  await expect.poll(() => fixture.indicatorRequests.length).toBe(computations + 1);
  expect(fixture.indicatorRequests.at(-1)!.scope).toEqual({ instrumentId: 1, timeframe: tf, from: at, to: shift(at, tf, 2), asOf: closed.closeAt });
  const closeReads = fixture.reads.slice(reads).map(({ query }) => Object.fromEntries(query));
  // One saved-history confirmation; candle pages only extend the live-following right margin.
  expect(closeReads.filter((query) => query.limit === "1")).toEqual([{ instrumentId: "1", timeframe: "1m", limit: "1" }]);
  for (const query of closeReads.filter((entry) => entry.limit === undefined)) { expect(query.timeframe).toBe(tf); expect(query.from).toBe(String(at)); expect(Number(query.to)).toBeGreaterThan(at); }
  const afterClose = fixture.reads.length; const afterIncrement = fixture.indicatorRequests.length;
  await liveSend(page, "candle", { ...ctx, candle: candle({ close: "120", volume: "999" }) }); await liveSend(page, "candle", { ...ctx, candle: closed }); await hover(at, "12", "108", false);
  const next = candle({ openAt: shift(at, tf, 1), closeAt: shift(at, tf, 2), close: "110", volume: "2" }); await liveSend(page, "candle", { ...ctx, candle: next }); await hover(next.openAt, "2", "110", true);
  // Provisional updates and the next open period never read or request anything.
  expect(fixture.reads).toHaveLength(afterClose); expect(fixture.indicatorRequests).toHaveLength(afterIncrement);
  await page.screenshot({ path: test.info().outputPath(`live-${tf}-sequence.png`) });
  const bounds = (await plot(page).boundingBox())!;
  await page.mouse.move(bounds.x + 200, bounds.y + 180); await page.mouse.down(); await page.mouse.move(bounds.x + 500, bounds.y + 180, { steps: 8 });
  await liveSend(page, "candle", { ...ctx, candle: { ...next, volume: "3" } }); await page.waitForTimeout(100);
  expect(fixture.reads).toHaveLength(afterClose); expect(fixture.indicatorRequests).toHaveLength(afterIncrement); await page.mouse.up();
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await page.waitForTimeout(250);
  const past = structuredClone(fixture.workspace().views[1]); const count = fixture.reads.length; const indicatorCount = fixture.indicatorRequests.length;
  const transform = await plot(page).locator("svg[data-chart-rsi] path").first().getAttribute("transform");
  await liveSend(page, "candle", { ...ctx, candle: { ...next, volume: "4" } }); await page.waitForTimeout(100);
  expect(fixture.workspace().views[1]).toEqual(past); expect(fixture.reads).toHaveLength(count); expect(fixture.indicatorRequests).toHaveLength(indicatorCount);
  expect(await plot(page).locator("svg[data-chart-rsi] path").first().getAttribute("transform")).toBe(transform);
  await page.evaluate(() => (window as unknown as { __chartLiveFixture: BrowserLiveFixture }).__chartLiveFixture.sessions.at(-1)!.close());
  await expect(status).toContainText("устарели"); await expect.poll(async () => (await liveSessions(page)).length).toBe(2);
  await liveSend(page, "snapshot", { ...ctx, closedThrough: shift(at, tf, 2), candles: [closed, { ...next, confirmed: true, complete: true, volume: "5" }, candle({ openAt: shift(at, tf, 2), closeAt: shift(at, tf, 3) })] });
  // The reconnect snapshot proposes a horizon the saved history has not reached: one confirmation read, no increment.
  await expect(status).toHaveText("Live · неполный период"); expect(fixture.workspace().views[1]).toEqual(past);
  await expect.poll(() => fixture.reads.length).toBe(count + 1);
  expect(fixture.reads.slice(count).map(({ query }) => Object.fromEntries(query))).toEqual([{ instrumentId: "1", timeframe: "1m", limit: "1" }]); expect(fixture.indicatorRequests).toHaveLength(indicatorCount);
  await page.getByRole("link", { name: "Настройки", exact: true }).click(); await expect.poll(async () => (await liveSessions(page)).filter((session) => !session.closed).length).toBe(0);
  await page.waitForTimeout(1100); expect(await liveSessions(page)).toHaveLength(2);
  await page.getByRole("link", { name: "График", exact: true }).click(); await expect.poll(async () => (await liveSessions(page)).length).toBe(3);
  await page.getByLabel("Таймфрейм", { exact: true }).selectOption(tf === "1m" ? "5m" : "1m"); await expect.poll(async () => (await liveSessions(page)).length).toBe(4);
  expect((await liveSessions(page))[2]!.closed).toBe(true); expect((await liveSessions(page))[3]!.timeframe).toBe(tf === "1m" ? "5m" : "1m");
  await page.getByRole("button", { name: "Выйти", exact: true }).click(); await expect.poll(async () => (await liveSessions(page)).filter((session) => !session.closed).length).toBe(0);
  expect(fixture.errors).toEqual([]);
});

test("all timeframes use latest, monthly navigation is bounded and mobile selector fits viewport", async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 812 });
  const { reads, errors } = await chartFixture(page);
  await page.goto("/chart");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  await expect(page.getByText(/Свечей в кеше/)).toHaveCount(0);
  await page.getByLabel("Таймфрейм", { exact: true }).selectOption("5m");
  await expect(plot(page)).toHaveAttribute("aria-label", /5m$/);
  await expect.poll(() => reads.at(-1)?.query.get("timeframe")).toBe("5m");
  expect(reads.at(-1)!.query.has("from")).toBe(false);
  await page.getByRole("button", { name: "Выбрать инструмент: BTCUSDT, bybit" }).click();
  await page.getByLabel("Инструмент или биржа").fill("other");
  await page.getByRole("button", { name: "ETHUSDT other · linear" }).click();
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 1m$/);
  await expect.poll(() => reads.at(-1)?.query.get("instrumentId")).toBe("2");
  await page.getByLabel("Таймфрейм", { exact: true }).selectOption("1M");
  await expect.poll(() => reads.at(-1)?.query.get("timeframe")).toBe("1M");
  expect(reads.at(-1)!.query.has("from")).toBe(false);
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  const rect = (await plot(page).boundingBox())!;
  await page.mouse.move(rect.x + 25, rect.y + 150); await page.mouse.down(); await page.mouse.move(rect.x + 290, rect.y + 150, { steps: 10 }); await page.mouse.up();
  await expect.poll(() => reads.filter((item) => item.query.has("from") && item.query.get("timeframe") === "1M").length).toBeGreaterThan(0);
  for (const read of reads.filter((item) => item.query.has("from") && item.query.get("timeframe") === "1M")) {
    expect(Number(read.query.get("to")) - Number(read.query.get("from"))).toBeLessThanOrEqual(1830 * 86400);
  }
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  expect(errors).toEqual([]);
});

test("viewport layout and saved workspace restore per-instrument timeframe, UTC window, pins and manual Y", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const from = 1_796_040_000 - 60 * 1000; const to = from + 60 * 200;
  const fixture = await chartFixture(page, { revision: 7, selectedInstrumentId: 1, pins: [{ instrumentId: 1, color: "#cc3366" }, { instrumentId: 2, color: null }], indicators: [], rsiPanelRatio: 0.25, views: {
    1: { timeframe: "5m", from, to, priceRange: { min: 90, max: 150 } },
    2: { timeframe: "1h", from: null, to: null, priceRange: null },
  } });
  await page.goto("/chart");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  expect(fixture.reads[0]!.query.get("from")).toBe(String(from)); expect(fixture.reads[0]!.query.get("to")).toBe(String(to));
  await expect(page.getByLabel("Таймфрейм", { exact: true })).toHaveValue("5m");
  await expect(page.getByText("Таймфрейм", { exact: true })).toHaveCount(0);
  await expect(page.getByRole("button", { name: /Управление графиком/ })).toHaveCount(0);
  const actions = (await page.locator('[data-slot="app-header-actions"]').boundingBox())!;
  expect(1440 - actions.x - actions.width).toBeLessThanOrEqual(17);
  const bounds = (await plot(page).boundingBox())!;
  expect(900 - bounds.y - bounds.height).toBeLessThanOrEqual(24); expect(bounds.height).toBeGreaterThan(700);
  const sidebar = page.getByRole("complementary", { name: "Закреплённые инструменты" });
  const btc = sidebar.getByRole("button", { name: "Открыть BTCUSDT, bybit" });
  const eth = sidebar.getByRole("button", { name: "Открыть ETHUSDT, other" });
  await expect(sidebar.getByRole("button", { name: /^(Выше|Ниже)/ })).toHaveCount(0);
  const symbol = (await btc.getByText("BTCUSDT").boundingBox())!;
  const exchange = (await btc.getByText("bybit").boundingBox())!;
  expect(exchange.x).toBeGreaterThan(symbol.x + symbol.width);
  expect(Math.abs(exchange.y + exchange.height / 2 - symbol.y - symbol.height / 2)).toBeLessThan(2);
  await eth.dragTo(btc);
  await expect.poll(() => fixture.workspace().pins.map((pin) => pin.instrumentId)).toEqual([2, 1]);
  await expect(btc).toHaveAttribute("aria-current", "true");
  const flag = sidebar.getByLabel("Цвет флажка BTCUSDT");
  await flag.click();
  await page.getByRole("button", { name: "Снять флажок" }).click();
  await expect(flag.locator("svg")).toHaveAttribute("fill", "none");
  await flag.click();
  await page.getByLabel("Другой цвет").evaluate((node) => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(node, "#123456");
    node.dispatchEvent(new Event("input", { bubbles: true })); node.dispatchEvent(new Event("change", { bubbles: true }));
  });
  await expect.poll(() => fixture.workspace().pins.find((pin) => pin.instrumentId === 1)?.color).toBe("#123456");
  await page.keyboard.press("Escape");
  await sidebar.getByRole("button", { name: "Убрать закрепление BTCUSDT" }).click();
  await expect.poll(() => fixture.workspace().pins.map((pin) => pin.instrumentId)).toEqual([2]);
  expect(fixture.workspace().views[1]?.priceRange).toEqual({ min: 90, max: 150 });
  await page.getByRole("button", { name: "Закрепить BTCUSDT", exact: true }).click();
  await sidebar.getByRole("button", { name: "Открыть ETHUSDT, other" }).click();
  await expect(page.getByLabel("Таймфрейм", { exact: true })).toHaveValue("1h");
  await sidebar.getByRole("button", { name: "Открыть BTCUSDT, bybit" }).click();
  await expect(page.getByLabel("Таймфрейм", { exact: true })).toHaveValue("5m");
  await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  const rect = (await plot(page).boundingBox())!;
  await page.mouse.move(rect.x + rect.width - 20, rect.y + 180); await page.mouse.down(); await page.mouse.move(rect.x + rect.width - 20, rect.y + 230, { steps: 8 }); await page.mouse.up();
  await expect.poll(() => JSON.stringify(fixture.workspace().views[1]?.priceRange)).not.toBe(JSON.stringify({ min: 90, max: 150 }));
  const saved = structuredClone(fixture.workspace()); const readCount = fixture.reads.length;
  await page.reload(); await expect.poll(() => fixture.reads.length).toBeGreaterThan(readCount);
  await expect(page.getByLabel("Таймфрейм", { exact: true })).toHaveValue("5m");
  const restored = fixture.reads.at(-1)!.query;
  expect(restored.get("from")).toBe(String(saved.views[1]!.from)); expect(restored.get("to")).toBe(String(saved.views[1]!.to));
  expect(fixture.workspace().views[1]?.priceRange).toEqual(saved.views[1]?.priceRange);
  expect(fixture.workspace().pins).toEqual(saved.pins);
  expect(await page.evaluate(() => document.documentElement.scrollHeight <= window.innerHeight)).toBe(true);
  expect(fixture.errors).toEqual([]);
});

test("rapid ordinary instrument switches discard delayed history and indicator responses and restore saved views", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const end = 1_796_040_000;
  const views = {
    1: { timeframe: "5m" as const, from: end - 20 * 300, to: end, priceRange: { min: 90, max: 150 } },
    2: { timeframe: "1h" as const, from: end - 20 * 3600, to: end, priceRange: { min: 900, max: 1500 } },
  };
  const pins = [{ instrumentId: 1, color: "#cc3366" }, { instrumentId: 2, color: "#123456" }];
  const fixture = await chartFixture(page, { revision: 7, selectedInstrumentId: 1, views, pins, indicators: [savedRsi("switch-rsi", 14)], rsiPanelRatio: 0.25 });
  let releaseHistory!: () => void; let releaseIndicator!: () => void;
  const historyGate = new Promise<void>((resolve) => { releaseHistory = resolve; });
  const indicatorGate = new Promise<void>((resolve) => { releaseIndicator = resolve; });
  let historyHeld = false; let indicatorHeld = false; let historyReleased = false; let indicatorReleased = false;
  const reads: { id: number; tf: string; from: number; to: number }[] = [];
  await page.route("**/v1/chart/bars?*", async (route) => {
    const query = new URL(route.request().url()).searchParams;
    const id = Number(query.get("instrumentId")); const tf = query.get("timeframe")!;
    const from = query.has("from") ? Number(query.get("from")) : end - 60;
    const to = query.has("to") ? Number(query.get("to")) : end;
    reads.push({ id, tf, from, to });
    const hold = id === 1 && !historyHeld;
    if (hold) { historyHeld = true; await historyGate; }
    const price = id === 1 ? (hold ? 111 : 121) : 1121;
    const bars = Array.from({ length: distance(from, to, tf) }, (_, i) => ({ openAt: shift(from, tf, i), closeAt: shift(from, tf, i + 1), open: String(price), high: String(price + 2), low: String(price - 1), close: String(price + 1), volume: "10", turnover: "1000" }));
    try { await route.fulfill({ json: { bars, from, to, latestAnchor: { closeAt: end }, nextCursor: null, coverage: { status: "observed_only" } } }); }
    finally { if (hold) historyReleased = true; }
  });
  await page.route("**/v1/chart/indicator-requests", async (route) => {
    const { scope, instances } = route.request().postDataJSON() as { scope: IndicatorScope; instances: IndicatorComputation[] };
    const hold = scope.instrumentId === 2 && !indicatorHeld;
    if (hold) { indicatorHeld = true; await indicatorGate; }
    const result = chartIndicatorResponseFixture(scope, instances);
    for (const item of result.instances) for (const point of item.values) if (point.value !== null) point.value = scope.instrumentId === 1 ? "31.12345678" : hold ? "91.12345678" : "61.12345678";
    try { await route.fulfill({ json: result }); } finally { if (hold) indicatorReleased = true; }
  });
  const sidebar = page.getByRole("complementary", { name: "Закреплённые инструменты" });
  const open = (id: number) => sidebar.getByRole("button", { name: id === 1 ? "Открыть BTCUSDT, bybit" : "Открыть ETHUSDT, other" }).click();
  const stroke = plot(page).locator("svg[data-chart-rsi] path");
  const canvas = plot(page).locator("canvas").first();
  const hover = async (price: number) => {
    await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
    const box = (await canvas.boundingBox())!;
    await page.mouse.move(box.x + box.width / 2, box.y + 80);
    await expect(page.getByLabel("Свеча под курсором")).toContainText(`O ${price} `);
  };
  try {
    await page.goto("/chart"); await expect.poll(() => historyHeld).toBe(true);
    await open(2); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 1h$/);
    await expect.poll(() => indicatorHeld).toBe(true); await hover(1121);
    await open(1); await expect(plot(page)).toHaveAttribute("aria-label", /BTCUSDT, bybit, 5m$/);
    await expect(stroke).toHaveAttribute("d", /31\.12345678/); await hover(121);
    releaseHistory(); releaseIndicator();
    await expect.poll(() => historyReleased && indicatorReleased).toBe(true);
    await hover(121); await expect(stroke).toHaveAttribute("d", /31\.12345678/);
    await open(2); await expect(stroke).toHaveAttribute("d", /61\.12345678/); await hover(1121);
    await expect.poll(() => fixture.workspace().selectedInstrumentId).toBe(2);
    expect(fixture.workspace().views).toEqual(views); expect(fixture.workspace().pins).toEqual(pins);
    const before = reads.length;
    await page.reload(); await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 1h$/);
    await expect(stroke).toHaveAttribute("d", /61\.12345678/); await hover(1121);
    expect(reads.slice(before)[0]).toEqual({ id: 2, tf: "1h", from: views[2].from, to: views[2].to });
    expect(fixture.workspace().views).toEqual(views); expect(fixture.workspace().pins).toEqual(pins);
    expect(fixture.errors).toEqual([]);
  } finally { releaseHistory(); releaseIndicator(); }
});

test("visible save retry, conflict reload without stale replay, and mobile watchlist", async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 812 });
  const fixture = await chartFixture(page);
  await page.goto("/chart"); await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  fixture.failWrite();
  await page.getByRole("button", { name: "Закрепить BTCUSDT", exact: true }).click();
  await expect(page.getByRole("alert")).toContainText("503");
  await page.getByRole("button", { name: "Повторить сохранение" }).click();
  await expect(page.getByRole("alert")).toHaveCount(0);
  await expect.poll(() => fixture.workspace().pins.length).toBe(1);
  await page.getByRole("button", { name: "Закреплённые инструменты", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Закреплённые инструменты" });
  await expect(dialog.getByRole("button", { name: "Открыть BTCUSDT, bybit" })).toBeVisible();
  await dialog.getByLabel("Цвет флажка BTCUSDT").click();
  await page.getByRole("button", { name: "#2962ff" }).click();
  await expect.poll(() => fixture.workspace().pins[0]?.color).toBe("#2962ff");
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  fixture.conflictWrite(); const writesBefore = fixture.writes.length;
  const priorView = structuredClone(fixture.workspace().views[1]);
  await page.getByLabel("Таймфрейм", { exact: true }).selectOption("5m");
  await expect(page.getByRole("status").filter({ hasText: "другой вкладке" })).toBeVisible();
  await expect(plot(page)).toHaveAttribute("aria-label", /ETHUSDT, other, 1m$/);
  expect(fixture.writes.length).toBe(writesBefore + 1);
  expect(fixture.workspace().views[1]).toEqual(priorView);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth && document.documentElement.scrollHeight <= window.innerHeight)).toBe(true);
  expect(fixture.errors).toEqual([]);
});

async function indicatorPixels(page: Page) {
  const canvas = await plot(page).evaluate((host) => {
    let magenta = 0; let best = { cyan: 0, gapCyan: 0, height: 0 };
    for (const canvas of host.querySelectorAll("canvas")) {
      const { width, height } = canvas; if (!width || !height) continue;
      const data = canvas.getContext("2d")!.getImageData(0, 0, width, height).data; let cyan = 0; let gapCyan = 0;
      for (let index = 0; index < data.length; index += 4) {
        if (data[index + 3]! < 200) continue;
        const r = data[index]!; const g = data[index + 1]!; const b = data[index + 2]!;
        if (r > 220 && g < 30 && b > 220) magenta += 1;
        if (r < 30 && g > 220 && b > 220) {
          cyan += 1; const x = index / 4 % width; const y = Math.floor(index / 4 / width);
          if (x > width * 0.42 && x < width * 0.46 && y > height * 0.45 && y < height * 0.55) gapCyan += 1;
        }
      }
      if (cyan > best.cyan) best = { cyan, gapCyan, height };
    }
    return { magenta, ...best };
  });
  const svg = plot(page).locator("svg[data-chart-rsi]");
  if (!await svg.count()) return canvas;
  // Capture the real composited element, not a separately rasterized copy of SVG markup.
  const pixels = await svgScreenshotPixels(page, await svg.screenshot({ scale: "css" }));
  return { magenta: canvas.magenta + pixels.magenta, cyan: pixels.cyan, gapCyan: pixels.gapCyan, height: pixels.height };
}
async function svgScreenshotPixels(page: Page, png: Buffer, probe?: { x: number; y: number }) {
  return page.evaluate(async ({ base64, probe }) => {
    const image = new Image(); image.src = `data:image/png;base64,${base64}`; await image.decode();
    const canvas = document.createElement("canvas"); canvas.width = image.width; canvas.height = image.height;
    const context = canvas.getContext("2d")!; context.drawImage(image, 0, 0);
    const data = context.getImageData(0, 0, image.width, image.height).data;
    let cyan = 0; let magenta = 0; let gapCyan = 0; let probeCyan = 0;
    for (let index = 0; index < data.length; index += 4) {
      if (data[index + 3]! < 200) continue;
      const r = data[index]!; const g = data[index + 1]!; const b = data[index + 2]!;
      if (r > 220 && g < 30 && b > 220) magenta += 1;
      if (r < 30 && g > 220 && b > 220) {
        const x = index / 4 % image.width; const y = Math.floor(index / 4 / image.width); cyan += 1;
        if (x > image.width * 0.42 && x < image.width * 0.46 && y > image.height * 0.45 && y < image.height * 0.55) gapCyan += 1;
        if (probe && Math.abs(x - probe.x) <= 3 && Math.abs(y - probe.y) <= 3) probeCyan += 1;
      }
    }
    return { cyan, magenta, gapCyan, probeCyan, width: image.width, height: image.height };
  }, { base64: png.toString("base64"), probe });
}
const nativeSeparators = (page: Page) => plot(page).locator('div[style*="row-resize"][style*="absolute"]');

test("same saved history renders the Rust oracle RSI and independent pivot rays", async ({ page }) => {
  const oracle = JSON.parse(readFileSync(new URL("../test/chart-rust-oracle.json", import.meta.url), "utf8")) as {
    bars: import("../src/lib/chart-api").ChartBar[];
    response: import("../src/lib/chart-indicators").IndicatorResponse;
  };
  const { scope, instances } = oracle.response;
  const [pivot, rsi] = instances;
  const settings = instances.map(({ instance }, index): ChartIndicator => ({ computation: instance, visible: true, presentation: { color: index === 0 ? "#ff00ff" : "#00ffff", width: 3, lineStyle: "solid", overbought: 70, oversold: 30 } }));
  await page.setViewportSize({ width: 1440, height: 900 });
  const fixture = await chartFixture(page, indicatorWorkspace(settings));
  await page.route("**/v1/instruments*", (route) => route.fulfill({ json: { instruments: [{ id: scope.instrumentId, symbol: "BTCUSDT", exchange: "bybit", category: "linear", status: "Trading" }] } }));
  await page.route("**/v1/chart/bars?*", (route) => {
    const query = new URL(route.request().url()).searchParams;
    const from = query.has("from") ? Number(query.get("from")) : scope.asOf - 60;
    const to = query.has("to") ? Number(query.get("to")) : scope.asOf;
    return route.fulfill({ json: { bars: oracle.bars.filter((bar) => bar.openAt >= from && bar.openAt < to), from, to, nextCursor: null, latestAnchor: { closeAt: scope.asOf }, coverage: { status: "observed_only" } } });
  });
  const requests: { scope: IndicatorScope; instances: { instanceId: string; definitionId: string }[] }[] = [];
  await page.route("**/v1/chart/indicator-requests", (route) => {
    const body = route.request().postDataJSON() as { scope: IndicatorScope; instances: { instanceId: string; definitionId: string }[] };
    requests.push(body);
    return route.fulfill({ json: { ...oracle.response, instances: instances.filter(({ instance }) => body.instances.some((requested) => requested.instanceId === instance.instanceId)) } });
  });
  await page.goto(`/chart${directChartSearch({ instrumentId: String(scope.instrumentId), tf: scope.timeframe, from: String(scope.from), to: String(scope.to) })}`);
  await expect(page.getByLabel("Состояние индикаторов")).toContainText("RSI: готов");
  // Both layers are dispatched by parallel workers; their arrival order is a scheduling artefact.
  expect(requests.map((request) => request.instances.map((instance) => instance.instanceId)).sort()).toEqual([[pivot!.instance.instanceId], [rsi!.instance.instanceId]].sort());
  expect(requests.every((request) => JSON.stringify(request.scope) === JSON.stringify(scope))).toBe(true);
  const stroke = plot(page).locator("svg[data-chart-rsi] path");
  const expected = rsi!.values.map((point, index) => `${index === 0 ? "M" : "L"}${(point.openAt - scope.from) / 60} ${Number(point.value)}`).join(" ");
  await expect(stroke).toHaveAttribute("d", expected);
  const transform = await stroke.evaluate((node) => {
    const matrix = (node as SVGPathElement).transform.baseVal.consolidate()!.matrix;
    const box = node.closest("svg")!.getBoundingClientRect();
    return { a: matrix.a, e: matrix.e, x: box.x, y: box.y };
  });
  // Probe actual painted ray rows using the shared native time axis. Each ends at its own Rust timestamp.
  const price = plot(page).locator("canvas").first();
  const rect = (await price.boundingBox())!;
  const rays = pivot!.objects;
  const probe = async () => price.evaluate((canvas, params) => {
    const c = canvas as HTMLCanvasElement;
    const box = c.getBoundingClientRect(); const ratio = c.width / box.width;
    const img = c.getContext("2d")!.getImageData(0, 0, c.width, c.height);
    const rows: { y: number; left: number; right: number }[] = [];
    for (let y = 0; y < c.height; y++) {
      let left = c.width; let right = -1;
      for (let x = 0; x < c.width; x++) {
        const i = (y * c.width + x) * 4;
        if (img.data[i]! > 220 && img.data[i + 1]! < 30 && img.data[i + 2]! > 220) { left = Math.min(left, x); right = x; }
      }
      if (right - left > params.a * ratio / 2) rows.push({ y: y * box.height / c.height, left: left / ratio, right: right / ratio });
    }
    return rows;
  }, { a: transform.a });
  const x = (at: number) => transform.e + transform.a * (at - scope.from) / 60;
  await expect.poll(async () => (await probe()).length).toBeGreaterThanOrEqual(rays.length);
  const rows = await probe();
  for (const ray of rays) {
    const left = Math.max(0, x(ray.anchorAt)); const right = Math.min(rect.width - 1, x(ray.endedAt ?? scope.asOf));
    const row = rows.find((row) => Math.abs(row.left - left) < 5 && Math.abs(row.right - right) < 5);
    expect(row, `painted ray ${ray.price}`).toBeDefined();
    await page.mouse.move(rect.x + (left + right) / 2, rect.y + row!.y);
    await expect(page.getByLabel("Свеча под курсором")).toContainText(`Экстремум ${ray.price}`);
  }
  await page.mouse.move(transform.x + x(scope.from + 2 * 60), rect.y + 20);
  await expect(page.getByLabel("Свеча под курсором")).toContainText(`RSI (2): ${rsi!.values[2]!.value}`);
  expect(fixture.errors).toEqual([]);
});

for (const [name, score, warming] of [["Бычьи", 88], ["Медвежьи", 0], ["Бычьи", undefined], ["Бычьи", 88, true]] as const) test(`triangle quality ${name} ${score ?? "v1"} on canvas and hover${warming ? " during warmup" : ""}`, async ({ page }) => {
  await page.addInitScript(() => {
    const draw = CanvasRenderingContext2D.prototype.fillText;
    CanvasRenderingContext2D.prototype.fillText = function (text, x, y, maxWidth) {
      draw.call(this, text, x, y, maxWidth);
      if (text.endsWith("/100") && x >= 0 && y > 15 && x + this.measureText(text).width < this.canvas.clientWidth && y < this.canvas.clientHeight)
        this.canvas.dataset.score = text;
    };
  });
  const fixture = await chartFixture(page, undefined, response => {
    const t = response.instances[0]!.triangles![0]!;
    if (warming) response.instances[0]!.quality = { status: "warmup", observed: 13, required: 48 };
    const end = Math.min(response.scope.to, response.scope.asOf) - 600;
    const shift = end - 3600 - t.startAt;
    t.startAt += shift; t.availableAt = t.endAt = end; t.pole = null;
    for (const touch of t.touches) touch.at += shift;
    if (score !== undefined) t.quality = score;
  });
  if (score !== undefined) await page.route("**/v1/chart/indicators?triangleVersion=2", route => route.fulfill({ json: geometryCatalog }));
  await page.goto("/chart"); await pricePane(page);
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Индикаторы" });
  await dialog.getByRole("button", { name: `Добавить ${name} треугольники ${score !== undefined ? "v2" : "v1"}` }).click();
  await expect(page.getByLabel("Состояние индикаторов")).toContainText(`${name} треугольники: ${warming ? "прогрев 13/48" : "готов"}`);
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  if (warming) await expect(page.getByLabel("Состояние индикаторов")).toBeVisible();
  const pane = await pricePane(page);
  const label = plot(page).locator("canvas[data-score]");
  if (score !== undefined) await expect(label).toHaveAttribute("data-score", `5m · ${score}/100`);
  else await expect(label).toHaveCount(0);
  const tooltip = page.getByLabel("Свеча под курсором");
  for (let x = pane.width - 10; x > 0; x -= 24) {
    await page.mouse.move(pane.x + x, pane.y + pane.height / 2);
    if ((await tooltip.textContent())?.includes("Треугольник")) break;
  }
  await expect(tooltip).toContainText(score === undefined ? "Треугольник 5m · симметричный" : `Треугольник 5m · качество ${score}/100`);
  expect(fixture.errors).toEqual([]);
});

test("directional triangles restore independent layers and visibility after reload", async ({ page }) => {
  const fixture = await chartFixture(page);
  await page.route("**/v1/chart/indicators?triangleVersion=2", route => route.fulfill({ json: { ...chartIndicatorCatalogFixture,
    definitions: chartIndicatorCatalogFixture.definitions.filter(d => d.id !== "triangles") } }));
  await page.goto("/chart"); await pricePane(page);
  const open = page.getByRole("button", { name: "Индикаторы", exact: true });
  const dialog = page.getByRole("dialog", { name: "Индикаторы" });
  await open.click();
  await expect(dialog.getByRole("button", { name: "Добавить Треугольники", exact: true })).toHaveCount(0);
  for (const name of ["Бычьи треугольники", "Медвежьи треугольники"]) {
    await dialog.getByRole("button", { name: `Добавить ${name} v1` }).click();
    await expect(page.getByLabel("Состояние индикаторов")).toContainText(`${name}: готов`);
  }
  await expect.poll(() => fixture.workspace().indicators.length).toBe(2);
  const bear = fixture.workspace().indicators[1]!;
  const bull = dialog.getByRole("region", { name: "Бычьи треугольники 1" });
  const shape = bull.getByRole("checkbox", { name: "Бычий восходящий" });
  await shape.click(); await bull.getByRole("button", { name: "Применить Бычьи треугольники 1" }).click();
  await expect.poll(() => fixture.workspace().indicators[0]?.computation.params).toMatchObject({ bullishAscending: false, bullishSymmetrical: true });
  const saved = fixture.workspace().indicators;
  expect(saved[1]).toEqual(bear);
  expect(saved.map(i => i.computation.definitionId)).toEqual(["triangles_bullish", "triangles_bearish"]);
  expect(saved[0]!.computation.instanceId).not.toBe(bear.computation.instanceId);
  await expect.poll(() => fixture.indicatorRequests.at(-1)?.instances).toEqual([saved[0]!.computation]);
  const reload = async (visible: ChartIndicator[]) => {
    const before = fixture.indicatorRequests.length;
    await page.reload(); await pricePane(page);
    await expect(page.getByLabel("Состояние индикаторов")).toContainText("Медвежьи треугольники: готов");
    const calls = fixture.indicatorRequests.slice(before).map(r => r.instances);
    expect(calls).toHaveLength(visible.length);
    for (const item of visible) expect(calls).toContainEqual([item.computation]);
    await open.click(); await expect(shape).not.toBeChecked();
  };
  await reload(saved);
  await bull.getByRole("button", { name: "Скрыть Бычьи треугольники 1" }).click();
  await expect.poll(() => fixture.workspace().indicators).toEqual([{ ...saved[0], visible: false }, bear]);
  await reload([bear]);
  await expect(bull.getByRole("button", { name: "Показать Бычьи треугольники 1" })).toBeVisible();
  expect(fixture.errors).toEqual([]);
});

test("server rays, real RSI gap/width 5, native price-RSI resize and style changes preserve loaded navigation", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); const fixture = await chartFixture(page);
  await page.route("**/v1/chart/indicators?triangleVersion=2", (route) => route.fulfill({ json: { ...chartIndicatorCatalogFixture, definitions: chartIndicatorCatalogFixture.definitions.map((definition) => definition.id === "pivot-high-ray" ? { ...definition, version: 2, parameters: [...definition.parameters, { name: "confirmationMinutes", kind: "integer", default: 60, minimum: 1, maximum: 1440 }] } : definition) } }));
  await page.goto("/chart"); await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Индикаторы", exact: true });
  await dialog.getByRole("button", { name: "Добавить Экстремум" }).click();
  await expect.poll(() => fixture.indicatorRequests.length).toBe(1);
  const pivot = dialog.getByRole("region", { name: "Экстремум 1", exact: true });
  await expect(pivot.getByLabel("Таймфрейм экстремумов", { exact: true })).toHaveValue("60");
  await pivot.getByLabel("Таймфрейм экстремумов", { exact: true }).selectOption("240");
  await pivot.getByRole("button", { name: "Выбрать цвет", exact: true }).click();
  await page.getByRole("button", { name: "#4caf50", exact: true }).click();
  await expect(pivot.getByLabel("Цвет линии", { exact: true })).toHaveValue("#4caf50");
  await pivot.getByLabel("Цвет линии", { exact: true }).fill("#ff00ff"); await pivot.getByLabel("Толщина, px").fill("5"); await pivot.getByRole("button", { name: "Применить Экстремум 1" }).click();
  await expect.poll(() => fixture.indicatorRequests.length).toBe(2);
  await dialog.getByRole("button", { name: "Добавить RSI", exact: true }).click(); await expect.poll(() => fixture.indicatorRequests.length).toBe(3);
  const rsi = dialog.getByRole("region", { name: "RSI 2", exact: true }); await rsi.getByLabel("Цвет линии", { exact: true }).fill("#00ffff"); await rsi.getByLabel("Толщина, px").fill("5"); await rsi.getByRole("button", { name: "Применить RSI 2" }).click();
  for (const checkbox of await rsi.getByRole("checkbox").all()) await expect(checkbox).toBeDisabled();
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  await expect.poll(async () => (await indicatorPixels(page)).magenta).toBeGreaterThan(1000);
  await expect.poll(async () => (await indicatorPixels(page)).cyan).toBeGreaterThan(1000);
  expect((await indicatorPixels(page)).gapCyan).toBe(0); expect(fixture.indicatorRequests.every((request) => request.authenticated)).toBe(true);
  expect(fixture.indicatorRequests.at(-1)!.scope.asOf).toBe(1_796_040_000);
  expect(fixture.indicatorRequests.at(-1)!.instances.every((instance) => !("presentation" in instance))).toBe(true);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  const count = fixture.indicatorRequests.length; const reads = fixture.reads.length; const writes = fixture.writes.length;
  await expect(nativeSeparators(page)).toHaveCount(2);
  const divider = (await nativeSeparators(page).first().boundingBox())!; const before = (await indicatorPixels(page)).height;
  await page.mouse.move(divider.x + 150, divider.y + divider.height / 2); await page.mouse.down(); await page.mouse.move(divider.x + 150, divider.y - 60, { steps: 8 });
  await page.waitForTimeout(300); expect(fixture.reads).toHaveLength(reads); expect(fixture.indicatorRequests).toHaveLength(count); expect(fixture.writes).toHaveLength(writes);
  await page.mouse.up(); await expect.poll(async () => (await indicatorPixels(page)).height).toBeGreaterThan(before + 20);
  await expect.poll(() => fixture.writes.length).toBe(writes + 1);
  expect(fixture.writes.at(-1)!.operation.kind).toBe("rsiPanelRatio");
  await page.waitForTimeout(300); expect(fixture.reads).toHaveLength(reads); expect(fixture.indicatorRequests).toHaveLength(count); expect(fixture.writes).toHaveLength(writes + 1);
  const volumeDivider = (await nativeSeparators(page).nth(1).boundingBox())!; const height = (await indicatorPixels(page)).height;
  await page.mouse.move(volumeDivider.x + 100, volumeDivider.y + 4); await page.mouse.down(); await page.mouse.move(volumeDivider.x + 100, volumeDivider.y - 40, { steps: 4 }); await page.mouse.up(); await page.waitForTimeout(250);
  expect((await indicatorPixels(page)).height).toBe(height);
  await page.getByLabel("Тема интерфейса").selectOption("light"); await page.waitForTimeout(300); expect(fixture.reads).toHaveLength(reads); expect(fixture.indicatorRequests).toHaveLength(count);
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click(); await rsi.getByRole("button", { name: "Скрыть RSI 2" }).click(); await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  await expect(nativeSeparators(page)).toHaveCount(0);
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click(); await rsi.getByRole("button", { name: "Показать RSI 2" }).click(); await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  await expect(nativeSeparators(page)).toHaveCount(2); await expect.poll(async () => (await indicatorPixels(page)).cyan).toBeGreaterThan(1000);
  expect(fixture.indicatorRequests).toHaveLength(count);
  await page.getByLabel("Таймфрейм", { exact: true }).selectOption("5m"); await expect.poll(() => fixture.indicatorRequests.at(-1)?.scope.timeframe).toBe("5m");
  await expect.poll(() => fixture.indicatorRequests.filter(({ scope, instances }) => scope.timeframe === "5m" && instances[0]?.definitionId === "pivot-high-ray").map(({ instances }) => instances[0]!.params)).toContainEqual({ leftMinutes: 720, rightMinutes: 720, confirmationMinutes: 240 });
  await expect.poll(async () => (await indicatorPixels(page)).magenta).toBeGreaterThan(1000); expect(fixture.errors).toEqual([]);
});

test("indicator failures are visible and retryable without blocking candle navigation", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 900 }); const fixture = await chartFixture(page); fixture.failIndicators(true);
  await page.goto("/chart"); await expect.poll(async () => (await canvasPixels(page)).green).toBeGreaterThan(100);
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click(); const dialog = page.getByRole("dialog", { name: "Индикаторы", exact: true });
  await dialog.getByRole("button", { name: "Добавить RSI", exact: true }).click(); await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  await expect(page.getByRole("alert")).toContainText("indicator_resource_limit");
  const count = fixture.reads.length; const rect = (await plot(page).boundingBox())!;
  await page.mouse.move(rect.x + 150, rect.y + 100); await page.mouse.down(); await page.mouse.move(rect.x + 650, rect.y + 100, { steps: 8 }); await page.waitForTimeout(250); expect(fixture.reads).toHaveLength(count);
  await page.mouse.up(); await expect.poll(() => fixture.reads.length).toBeGreaterThan(count);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect(page.getByRole("alert")).toContainText("indicator_resource_limit");
  fixture.failIndicators(false); await page.getByRole("button", { name: "Повторить индикаторы" }).click(); await expect(page.getByRole("alert")).toHaveCount(0);
  await expect(page.getByLabel("Состояние индикаторов")).toContainText("готов"); expect(fixture.errors).toEqual([]);
});

test("RSI-divergence zones render full-height, show tooltip and dialog display-only style", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const fixture = await chartFixture(page, indicatorWorkspace([savedDivergence("saved-divergence")]), response => {
    const {from,to,asOf}=response.scope; const end=Math.min(to,asOf); const width=end-from;
    response.instances[0]!.zones?.forEach((z,i)=>{z.startAt=from+Math.floor(width*(i?0.80:0.65)/60)*60;z.endAt=i?null:from+Math.floor(width*0.75/60)*60;z.throughAt=z.endAt??end;});
  });
  await page.goto("/chart");
  await expect(page.getByLabel("Состояние индикаторов")).toContainText("RSI-дивергенция: готов");
  const chartHost = plot(page);
  await expect.poll(async () => (await divergencePixels(page)).bands).toBeGreaterThanOrEqual(2);
  const box = await chartHost.boundingBox();
  const bands = await divergenceBands(page);
  expect(bands.length).toBeGreaterThanOrEqual(1);
  expect(Math.min(...bands.map(({ height }) => height))).toBeGreaterThanOrEqual((box!.height - 2) * 0.7);
  await page.mouse.move(box!.x + bands[0]!.x + 10, box!.y + 100);
  await expect(page.getByLabel("Свеча под курсором")).toContainText("RSI-дивергенция");
  await expect(page.getByLabel("Свеча под курсором")).toContainText("кратность 2");
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Индикаторы", exact: true });
  await expect(dialog.getByLabel("Непрозрачность бычьей зоны, %")).toBeVisible();
  await expect(dialog.getByRole("textbox",{name:"Цвет бычьей зоны",exact:true})).toHaveValue("#22c55e");
  await dialog.getByLabel("Непрозрачность бычьей зоны, %").fill("34");
  await dialog.getByRole("button", { name: /Применить RSI-дивергенция 1/ }).click();
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  await expect.poll(async () => (await divergencePixels(page)).bands).toBeGreaterThanOrEqual(2);
  expect(fixture.workspace().indicators[0]!.presentation).toMatchObject({ bullishOpacity: 34 });
  expect(fixture.errors).toEqual([]);
});

const savedRsi = (instanceId: string, length: number, color = "#00ffff"): ChartIndicator => ({
  computation: { instanceId, definitionId: "rsi-wilder", version: 1, params: { length } }, visible: true,
  presentation: { color, width: 2, lineStyle: "solid", overbought: 70, oversold: 30 },
});
const indicatorWorkspace = (indicators: ChartIndicator[]): ChartWorkspace => ({ revision: 7, selectedInstrumentId: 1, pins: [], views: {}, indicators, rsiPanelRatio: 0.25 });
async function openIndicators(page: Page) {
  await page.getByRole("button", { name: "Индикаторы", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Индикаторы", exact: true });
  await expect(dialog.getByRole("button", { name: "Добавить RSI", exact: true })).toBeEnabled();
  return dialog;
}
async function renderedRsiRatio(page: Page) {
  const price = (await plot(page).boundingBox())!;
  const first = (await nativeSeparators(page).first().boundingBox())!;
  const last = (await nativeSeparators(page).nth(1).boundingBox())!;
  const priceHeight = first.y + 4 - price.y; // Native handle begins four pixels before the 1px separator.
  const rsiHeight = last.y - first.y - 1;
  return rsiHeight / (priceHeight + rsiHeight);
}

for (const width of [1440, 375]) test(`workspace indicators, hidden independent instances and final RSI ratio survive reload at ${width}px`, async ({ page }) => {
  await page.setViewportSize({ width, height: width === 375 ? 812 : 900 });
  const initial = indicatorWorkspace([savedRsi("saved-rsi-one", 14), savedRsi("saved-rsi-two", 28, "#aa77bb")]);
  const fixture = await chartFixture(page, initial);
  await page.goto("/chart"); await expect.poll(() => fixture.indicatorRequests.length).toBe(2);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  expect(fixture.writes.filter(({ operation }) => operation.kind === "indicators" || operation.kind === "rsiPanelRatio")).toHaveLength(0);
  const dialog = await openIndicators(page);
  await expect(dialog).toContainText("Сохраняются в вашем рабочем месте");
  const first = dialog.getByRole("region", { name: "RSI 1", exact: true });
  await first.getByLabel("Толщина, px").fill("5"); await first.getByLabel("Тип линии").selectOption("dotted");
  await first.getByLabel("Перекупленность").fill("75.5"); await first.getByLabel("Перепроданность").fill("24.5");
  await first.getByRole("button", { name: "Применить RSI 1" }).click();
  await expect.poll(() => fixture.workspace().indicators[0]!.presentation.width).toBe(5);
  await dialog.getByRole("region", { name: "RSI 2", exact: true }).getByRole("button", { name: "Скрыть RSI 2" }).click();
  await expect.poll(() => fixture.workspace().indicators[1]!.visible).toBe(false);
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  await expect.poll(async () => (await indicatorPixels(page)).cyan).toBeGreaterThan(1000);
  const writes = fixture.writes.length; const computations = fixture.indicatorRequests.length; const reads = fixture.reads.length;
  const divider = (await nativeSeparators(page).first().boundingBox())!;
  await page.mouse.move(divider.x + 120, divider.y + 4); await page.mouse.down(); await page.mouse.move(divider.x + 120, divider.y - 45, { steps: 6 });
  await page.waitForTimeout(250); expect(fixture.writes).toHaveLength(writes); expect(fixture.indicatorRequests).toHaveLength(computations);
  await page.mouse.up(); await expect.poll(() => fixture.workspace().rsiPanelRatio).toBeGreaterThan(0.28);
  await expect.poll(() => fixture.writes.length).toBe(writes + 1);
  expect(fixture.writes.at(-1)!.operation.kind).toBe("rsiPanelRatio");
  await page.waitForTimeout(250); expect(fixture.indicatorRequests).toHaveLength(2); expect(fixture.reads).toHaveLength(reads);
  const saved = structuredClone(fixture.workspace()); const writesBeforeReload = fixture.writes.length;
  expect(saved.indicators.map((item) => item.computation.instanceId)).toEqual(["saved-rsi-one", "saved-rsi-two"]);
  await page.reload(); await expect.poll(() => fixture.indicatorRequests.length).toBe(3);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  await expect.poll(async () => (await indicatorPixels(page)).cyan).toBeGreaterThan(1000);
  expect(await renderedRsiRatio(page)).toBeCloseTo(saved.rsiPanelRatio, 2);
  expect(fixture.indicatorRequests.at(-1)!.instances).toEqual([saved.indicators[0]!.computation]);
  const restored = await openIndicators(page);
  const restoredFirst = restored.getByRole("region", { name: "RSI 1", exact: true });
  await expect(restoredFirst.getByRole("spinbutton", { name: "Период RSI", exact: true })).toHaveValue("14"); await expect(restoredFirst.getByLabel("Цвет линии", { exact: true })).toHaveValue("#00ffff");
  await expect(restoredFirst.getByLabel("Толщина, px")).toHaveValue("5"); await expect(restoredFirst.getByLabel("Тип линии")).toHaveValue("dotted");
  await expect(restoredFirst.getByLabel("Перекупленность")).toHaveValue("75.5"); await expect(restoredFirst.getByLabel("Перепроданность")).toHaveValue("24.5");
  const hidden = restored.getByRole("region", { name: "RSI 2", exact: true });
  await expect(hidden.getByRole("spinbutton", { name: "Период RSI", exact: true })).toHaveValue("28"); await expect(hidden.getByLabel("Цвет линии", { exact: true })).toHaveValue("#aa77bb"); await expect(hidden.getByRole("button", { name: "Показать RSI 2" })).toBeVisible();
  await restored.getByRole("button", { name: "Закрыть", exact: true }).click();
  expect(fixture.workspace()).toEqual(saved); expect(fixture.writes).toHaveLength(writesBeforeReload);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth && document.documentElement.scrollHeight <= window.innerHeight)).toBe(true);
  expect(fixture.errors).toEqual([]);
});

for (const firstAddress of ["indicators", "rsiPanelRatio"] as const) test(`workspace conflict on ${firstAddress} replaces both optimistic addresses without replay`, async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 }); const fixture = await chartFixture(page, indicatorWorkspace([savedRsi("same-rsi-id", 14)]));
  await page.goto("/chart"); await expect.poll(async () => (await indicatorPixels(page)).cyan).toBeGreaterThan(1000);
  await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false");
  const authoritative = { ...structuredClone(fixture.workspace()), revision: fixture.workspace().revision + 5, indicators: [{ ...savedRsi("same-rsi-id", 50), presentation: { color: "#00ffff", width: 4, lineStyle: "solid" as const, overbought: 80, oversold: 20 } }], rsiPanelRatio: 0.42 };
  const writes = fixture.writes.length; const computations = fixture.indicatorRequests.length;
  fixture.conflictWrite(authoritative); const release = fixture.holdNextWrite();
  const editStyle = async () => {
    const dialog = await openIndicators(page); const card = dialog.getByRole("region", { name: "RSI 1", exact: true });
    await card.getByLabel("Цвет линии", { exact: true }).fill("#ff00ff"); await card.getByLabel("Толщина, px").fill("5"); await card.getByRole("button", { name: "Применить RSI 1" }).click();
    await dialog.getByRole("button", { name: "Закрыть", exact: true }).click();
  };
  const resize = async () => {
    const divider = (await nativeSeparators(page).first().boundingBox())!;
    await page.mouse.move(divider.x + 120, divider.y + 4); await page.mouse.down(); await page.mouse.move(divider.x + 120, divider.y - 40, { steps: 6 }); await page.mouse.up();
  };
  try {
    if (firstAddress === "indicators") { await editStyle(); await resize(); } else { await resize(); await editStyle(); }
    await expect.poll(() => fixture.writes.length).toBe(writes + 1); expect(fixture.writes.at(-1)!.operation.kind).toBe(firstAddress);
    await expect.poll(async () => (await indicatorPixels(page)).magenta).toBeGreaterThan(1000);
    expect(await renderedRsiRatio(page)).toBeGreaterThan(0.27);
    expect(fixture.workspace().indicators[0]!.presentation.color).toBe("#00ffff"); expect(fixture.workspace().rsiPanelRatio).toBe(0.25);
    expect(fixture.indicatorRequests).toHaveLength(computations);
    const stale = await openIndicators(page); await expect(stale.getByLabel("Цвет линии", { exact: true })).toHaveValue("#ff00ff");
  } finally { release(); }
  await expect(page.getByRole("status").filter({ hasText: "другой вкладке" })).toBeVisible();
  await expect(page.getByRole("dialog", { name: "Индикаторы", exact: true })).toHaveCount(0);
  await expect.poll(() => fixture.indicatorRequests.at(-1)?.instances[0]?.params).toEqual({ length: 50 });
  await expect.poll(async () => (await indicatorPixels(page)).cyan).toBeGreaterThan(1000);
  expect(await renderedRsiRatio(page)).toBeCloseTo(0.42, 2);
  const restored = await openIndicators(page); const card = restored.getByRole("region", { name: "RSI 1", exact: true });
  await expect(card.getByRole("spinbutton", { name: "Период RSI", exact: true })).toHaveValue("50"); await expect(card.getByLabel("Цвет линии", { exact: true })).toHaveValue("#00ffff"); await expect(card.getByLabel("Толщина, px")).toHaveValue("4");
  await restored.getByRole("button", { name: "Закрыть", exact: true }).click();
  await page.waitForTimeout(300); expect(fixture.workspace()).toEqual(authoritative); expect(fixture.writes).toHaveLength(writes + 1);
  expect(fixture.errors).toEqual([]);
});

test("retained SVG RSI is composited, aligned through pan/both zoom anchors/resize/DPR and never owns input or stale panes", async ({ page }) => {
  test.setTimeout(60_000);
  await page.setViewportSize({ width: 1440, height: 900 });
  const colors = ["#00ffff", "#ff00ff", "#ffff00", "#00ff00", "#ff8800"];
  const styles = ["solid", "dashed", "dotted", "solid", "dashed"] as const;
  const settings = colors.map((color, index): ChartIndicator => ({ ...savedRsi(`svg-${index}`, 10 + index, color), presentation: { color, width: 5 - index, lineStyle: styles[index]!, overbought: 70, oversold: 30 } }));
  const fixture = await chartFixture(page, indicatorWorkspace(settings), (response) => {
    const levels = [["20.12345678", "80.87654321"], ["40", "60"], ["50", "50"], ["10", "90"], ["35", "65"]];
    response.instances.forEach((instance) => { const index = settings.findIndex((setting) => setting.computation.instanceId === instance.instance.instanceId); instance.values = instance.values.map((point, position) => point.value === null ? point : { ...point, value: levels[index]![position < 80 ? 0 : 1]! }); });
  });
  const svg = plot(page).locator("svg[data-chart-rsi]"); const stages: unknown[] = [];
  const aligned = async (stage: string) => {
    await expect(plot(page).locator("..")).toHaveAttribute("aria-busy", "false"); await expect(svg).toHaveCount(1); await expect(svg.locator("path")).toHaveCount(5);
    const geometry = await svg.evaluate((node) => {
      const root = node as SVGSVGElement; const path = root.querySelector("path")!; const matrix = path.transform.baseVal.consolidate()!.matrix;
      const box = root.getBoundingClientRect(); const base = root.previousElementSibling as HTMLCanvasElement; const top = root.nextElementSibling as HTMLCanvasElement;
      const baseBox = base.getBoundingClientRect();
      const vertices = [...path.getAttribute("d")!.matchAll(/([ML])([-+\d.e]+) ([-+\d.e]+)/g)].map((match) => ({ kind: match[1], logical: Number(match[2]), value: Number(match[3]) }));
      const point = vertices.find((point) => point.kind === "L" && matrix.a * point.logical + matrix.e > box.width * 0.2 && matrix.a * point.logical + matrix.e < box.width * 0.7)!;
      const sample = { x: matrix.a * point.logical + matrix.e, y: matrix.d * point.value + matrix.f, logical: point.logical, value: point.value };
      const data = base.getContext("2d")!.getImageData(0, 0, base.width, base.height).data;
      const rows = new Uint32Array(base.height);
      // The final orange instance owns the overlapping native 30/70 threshold strokes.
      for (let index = 0; index < data.length; index += 4) if (data[index]! > 220 && data[index + 1]! > 100 && data[index + 1]! < 170 && data[index + 2]! < 40 && data[index + 3]! > 200) rows[Math.floor(index / 4 / base.width)]! += 1;
      const peak = (from: number, to: number) => { let best = Math.floor(base.height * from); for (let y = best; y < base.height * to; y += 1) if (rows[y]! > rows[best]!) best = y; return (best + 0.5) * box.height / base.height; };
      const y70 = peak(0.2, 0.4); const y30 = peak(0.6, 0.8); const nativeScale = (y70 - y30) / 40; const nativeZero = y30 - nativeScale * 30;
      return {
        sample, width: box.width, height: box.height, matrix: [matrix.a, matrix.b, matrix.c, matrix.d, matrix.e, matrix.f],
        alignedToBase: Math.max(Math.abs(box.x - baseBox.x), Math.abs(box.y - baseBox.y), Math.abs(box.width - baseBox.width), Math.abs(box.height - baseBox.height)),
        nativeYError: Math.abs(nativeZero + nativeScale * point.value - sample.y),
        hitTop: document.elementFromPoint(box.x + sample.x, box.y + sample.y) === top,
        x: box.x, y: box.y, dpr: devicePixelRatio, bitmapRatio: base.height / box.height,
        gapMoves: vertices.filter((point) => point.kind === "M").length,
        paths: [...root.querySelectorAll("path")].map((path) => ({ stroke: path.getAttribute("stroke"), width: path.getAttribute("stroke-width"), dash: path.getAttribute("stroke-dasharray"), effect: path.getAttribute("vector-effect") })),
      };
    });
    expect(geometry.alignedToBase).toBeLessThan(0.01); expect(geometry.nativeYError).toBeLessThan(1.5); expect(geometry.hitTop).toBe(true);
    expect(geometry.paths.map((path) => path.stroke)).toEqual(colors); expect(geometry.paths.map((path) => path.width)).toEqual(["5", "4", "3", "2", "1"]);
    expect(geometry.paths.map((path) => path.dash)).toEqual(["none", "16 12", "3 6", "none", "4 3"]); expect(geometry.paths.every((path) => path.effect === "non-scaling-stroke")).toBe(true);
    const png = await svg.screenshot({ path: test.info().outputPath(`svg-${stage}.png`), scale: "css" });
    const pixels = await svgScreenshotPixels(page, png, geometry.sample); expect(pixels.probeCyan).toBeGreaterThan(8);
    const origin = Math.min(...fixture.indicatorRequests.map((request) => request.scope.from));
    const time = new Intl.DateTimeFormat("ru-RU", { timeZone: "Europe/Berlin", hour: "2-digit", minute: "2-digit", hour12: false }).format(new Date((origin + geometry.sample.logical * 60) * 1000));
    await page.mouse.move(geometry.x + geometry.sample.x, geometry.y + geometry.sample.y);
    await expect(page.getByLabel("Свеча под курсором")).toContainText(time); await expect(page.getByLabel("Свеча под курсором")).toContainText(String(geometry.sample.value));
    stages.push({ stage, ...geometry, pixels }); return geometry;
  };
  await page.goto("/chart"); const initial = await aligned("initial"); expect(initial.gapMoves).toBe(2);
  expect((await indicatorPixels(page)).gapCyan).toBe(0);
  const before = JSON.stringify(fixture.workspace().views[1]);
  await page.mouse.move(initial.x + initial.width * 0.5, initial.y + initial.height * 0.5); await page.mouse.down();
  await page.mouse.move(initial.x + initial.width * 0.5 + 45, initial.y + initial.height * 0.5, { steps: 6 }); await page.mouse.up();
  await expect.poll(() => JSON.stringify(fixture.workspace().views[1])).not.toBe(before); await aligned("pan");
  for (const control of [false, true]) {
    const rect = (await svg.boundingBox())!; await page.mouse.move(rect.x + rect.width * 0.6, rect.y + rect.height * 0.5);
    if (control) await page.keyboard.down("Control");
    try { await page.mouse.wheel(0, -60); } finally { if (control) await page.keyboard.up("Control"); }
    await page.waitForTimeout(350); await aligned(control ? "cursor-zoom" : "right-zoom");
  }
  await page.setViewportSize({ width: 1280, height: 820 }); await aligned("viewport-resize");
  const divider = (await nativeSeparators(page).first().boundingBox())!;
  await page.mouse.move(divider.x + 120, divider.y + 4); await page.mouse.down(); await page.mouse.move(divider.x + 120, divider.y - 35, { steps: 6 }); await page.mouse.up(); await aligned("pane-resize");
  // Mid-session CDP DPR override does not necessarily change fancy-canvas's
  // devicePixelContentBoxSize. The fresh-context DPR=2 test below covers this axis.
  stages.push({ stage: "mid-session-dpr", status: "HARNESS_LIMITATION", replacement: "fresh-context DPR=2 test" });
  const dialog = await openIndicators(page);
  for (let index = 1; index <= 5; index += 1) await dialog.getByRole("button", { name: `Скрыть RSI ${index}`, exact: true }).click();
  await dialog.getByRole("button", { name: "Закрыть", exact: true }).click(); await expect(svg).toHaveCount(0); await expect(nativeSeparators(page)).toHaveCount(0);
  const show = await openIndicators(page); for (let index = 1; index <= 5; index += 1) await show.getByRole("button", { name: `Показать RSI ${index}`, exact: true }).click();
  await show.getByRole("button", { name: "Закрыть", exact: true }).click(); await aligned("show");
  await page.getByRole("link", { name: "Настройки", exact: true }).click(); await expect(svg).toBeHidden();
  await page.getByRole("link", { name: "График", exact: true }).click(); await aligned("route-reuse");
  await page.getByRole("button", { name: "Выйти", exact: true }).click(); await expect(page.locator("svg[data-chart-rsi]")).toHaveCount(0);
  expect(fixture.errors).toEqual([]); console.log(`CHART_SVG_CORRECTNESS ${JSON.stringify({ stages, disposal: "PASS", errors: fixture.errors })}`);
});

test("retained SVG RSI preserves composited width and alignment in a fresh DPR 2 context", async ({ browser }) => {
  const context = await browser.newContext({ viewport: { width: 1280, height: 820 }, deviceScaleFactor: 2 });
  try {
    const page = await context.newPage(); const setting = savedRsi("fresh-dpr-2", 14); setting.presentation.width = 5;
    const fixture = await chartFixture(page, indicatorWorkspace([setting])); await page.goto("/chart");
    const svg = plot(page).locator("svg[data-chart-rsi]"); await expect(svg).toHaveCount(1); await expect(svg.locator("path")).toHaveCount(1);
    const geometry = await svg.evaluate((node) => {
      const root = node as SVGSVGElement; const path = root.querySelector("path")!; const matrix = path.transform.baseVal.consolidate()!.matrix;
      const box = root.getBoundingClientRect(); const base = (root.previousElementSibling as HTMLCanvasElement).getBoundingClientRect();
      return { dpr: devicePixelRatio, width: box.width, height: box.height, xError: box.x - base.x, yError: box.y - base.y, widthError: box.width - base.width, heightError: box.height - base.height,
        sample: { x: matrix.a * 40 + matrix.e, y: matrix.d * 20.12345678 + matrix.f }, strokeWidth: path.getAttribute("stroke-width"), effect: path.getAttribute("vector-effect") };
    });
    expect(geometry.dpr).toBe(2); expect(geometry.strokeWidth).toBe("5"); expect(geometry.effect).toBe("non-scaling-stroke");
    for (const error of [geometry.xError, geometry.yError, geometry.widthError, geometry.heightError]) expect(Math.abs(error)).toBeLessThan(0.01);
    const device = await svgScreenshotPixels(page, await svg.screenshot({ path: test.info().outputPath("svg-fresh-dpr-2-device.png"), scale: "device" }), { x: geometry.sample.x * 2, y: geometry.sample.y * 2 });
    expect(Math.abs(device.width - geometry.width * 2)).toBeLessThanOrEqual(2); expect(device.probeCyan).toBeGreaterThan(8);
    expect(fixture.errors).toEqual([]); console.log(`CHART_SVG_DPR2 ${JSON.stringify({ geometry, device, errors: fixture.errors })}`);
    await page.getByRole("button", { name: "Выйти", exact: true }).click(); await expect(page.locator("svg[data-chart-rsi]")).toHaveCount(0);
  } finally { await context.close(); }
});
