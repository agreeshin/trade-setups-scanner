import { describe, expect, it, vi } from "vitest";
import type { IChartApi, ISeriesApi, ISeriesPrimitive, SeriesAttachedParameter } from "lightweight-charts";
import { chartIndicatorCatalogFixture, chartIndicatorResponseFixture, divergenceComputation, geometryCatalog, imbalanceComputation, pivotComputation, rsiComputation, triangleComputation } from "../../test/chart-indicator-fixture";
import { ChartDivergencePrimitive, ChartImbalancePrimitive, ChartIndicatorRenderer, ChartRayPrimitive, ChartRsiPrimitive, ChartTrianglePrimitive, indicatorTimeCoordinate } from "./chart-indicator-renderer";
import { createChartIndicator, imbalanceSegmentKey, parseIndicatorCatalog, parseIndicatorResponse, qualityLabel, type IndicatorId, type IndicatorScope, type IndicatorValue } from "./chart-indicators";

function fixture() {
  const panes: ReturnType<typeof pane>[] = [];
  function pane(name: string) {
    const element = document.createElement("div");
    const value = { name, height: 200, factor: 1, setStretchFactor: vi.fn((factor: number) => { value.factor = factor; }), getHeight: () => value.height,
      moveTo: vi.fn((index: number) => { panes.splice(panes.indexOf(value), 1); panes.splice(index, 0, value); }), setPreserveEmptyPane: vi.fn(), getHTMLElement: () => element };
    element.getBoundingClientRect = () => ({ top: panes.slice(0, panes.indexOf(value)).reduce((sum, item) => sum + item.height, 0) } as DOMRect);
    return value;
  }
  panes.push(pane("price"), pane("volume"));
  function series(name: string) {
    const primitives: ISeriesPrimitive[] = []; let hasValues = false; let stored: readonly { time?: number; value?: number; high?: number; low?: number }[] = [];
    return { name, primitives, setData: vi.fn((data: readonly { time?: number; value?: number; high?: number; low?: number }[]) => { stored = data; hasValues = data.some((point) => point.value !== undefined); }), data: () => stored, applyOptions: vi.fn(), priceToCoordinate: (price: number) => name === "candles" ? (150 - price) * 2 : hasValues ? 100 - price : null,
      priceScale: () => ({ applyOptions: vi.fn() }), createPriceLine: vi.fn(() => ({})), removePriceLine: vi.fn(), moveToPane: vi.fn(() => { const previous = panes.find((entry) => entry.name === "volume"); if (previous) previous.name = "rsi"; panes.push(pane("volume")); }),
      attachPrimitive: (primitive: ISeriesPrimitive) => { primitives.push(primitive); primitive.attached?.({ requestUpdate: vi.fn() } as unknown as SeriesAttachedParameter); },
      detachPrimitive: (primitive: ISeriesPrimitive) => { primitives.splice(primitives.indexOf(primitive), 1); primitive.detached?.(); } };
  }
  const candles = series("candles");
  const volumes = series("volume");
  const added: ReturnType<typeof series>[] = [];
  const scale = { width: () => 400, logicalToCoordinate: vi.fn((logical: number) => Number.isInteger(logical) ? 10 + logical * 10 : 0) };
  const chart = { panes: () => panes, timeScale: () => scale, applyOptions: vi.fn(),
    addSeries: vi.fn((_type: unknown, _options: unknown, index: number) => { if (!panes[index]) panes.push(pane("rsi")); const value = series("rsi"); added.push(value); return value; }),
    // Native v5.3 removeSeries destroys its series but does not call primitive.detached().
    removeSeries: vi.fn((value: ReturnType<typeof series>) => { added.splice(added.indexOf(value), 1); if (!added.length) { const index = panes.findIndex((entry) => entry.name === "rsi"); if (index >= 0) panes.splice(index, 1); } }) };
  return { chart: chart as unknown as IChartApi, candles: candles as unknown as ISeriesApi<"Candlestick">, volumes: volumes as unknown as ISeriesApi<"Histogram">, actualChart: chart, actualCandles: candles, panes, added, scale };
}
function canvasTarget(mediaSize = { width: 400, height: 200 }) {
  const context = { measureText: (text: string) => ({ width: text.length * 6 }), save: vi.fn(), restore: vi.fn(), beginPath: vi.fn(), rect: vi.fn(), clip: vi.fn(), setLineDash: vi.fn(), moveTo: vi.fn(), lineTo: vi.fn(), stroke: vi.fn(), arc: vi.fn(), fill: vi.fn(), fillRect: vi.fn(), fillText: vi.fn(), strokeStyle: "", fillStyle: "", lineWidth: 0, textAlign: "start", textBaseline: "alphabetic", font: "" };
  const target = { useMediaCoordinateSpace: (draw: (scope: unknown) => void) => draw({ context, mediaSize }) } as unknown as Parameters<ChartRayPrimitive["draw"]>[0];
  return { context, target };
}
function svgPane() {
  const table = document.createElement("table"); const row = table.insertRow();
  for (let index = 0; index < 3; index += 1) {
    const cell = row.insertCell(); cell.style.position = "relative";
    const host = document.createElement("div"); host.style.cssText = "position:relative;overflow:hidden;width:100%;height:100%";
    for (const zIndex of ["1", "2"]) { const canvas = document.createElement("canvas"); canvas.style.cssText = `position:absolute;left:0;top:0;z-index:${zIndex}`; host.append(canvas); }
    cell.append(host);
  }
  document.body.append(table);
  const host = row.cells[1]!.firstElementChild as HTMLDivElement;
  return { table, row, host, base: host.children[0] as HTMLCanvasElement, top: host.children[1] as HTMLCanvasElement };
}
const scope: IndicatorScope = { instrumentId: 7, timeframe: "5m", from: 60_000, to: 61_200, asOf: 61_800 };
const config = (id: IndicatorId, instanceId: string) => createChartIndicator(parseIndicatorCatalog(chartIndicatorCatalogFixture).definitions.find((item) => item.id === id)!, instanceId);

describe("bounded indicator Canvas primitives", () => {
  it("keeps warming v2 figures visible without leaking their score to ready v1", () => {
    const f = fixture();
    const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const legacy = config("triangles_bullish", "legacy");
    const geometry = createChartIndicator(parseIndicatorCatalog(geometryCatalog).definitions.find(d => d.id === "triangles_bullish")!, "geometry");
    const requested = [legacy.computation, geometry.computation];
    expect(requested.map(item => item.version)).toEqual([1, 2]);
    const response = chartIndicatorResponseFixture(scope, requested);
    response.instances[1]!.quality = { status: "warmup", observed: 13, required: 48 };
    response.instances[1]!.triangles![0]!.quality = 88;
    const parsed = parseIndicatorResponse(response, scope, requested);
    expect(parsed.instances.map(item => qualityLabel(item.quality))).toEqual(["готов", "прогрев 13/48"]);
    layer.update([legacy, geometry], parsed);
    const primitive = f.actualCandles.primitives.find(item => item instanceof ChartTrianglePrimitive)!;
    primitive.draw(canvasTarget().target);
    expect(primitive.describe("legacy/triangle-a")).toContain("бычий");
    expect(primitive.describe("legacy/triangle-a")).not.toContain("88/100");
    expect(primitive.describe("geometry/triangle-a")).toContain("качество 88/100");
    layer.dispose();
  });
  it("validates and renders the server score on boundaries and in the tooltip", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const bull = createChartIndicator(parseIndicatorCatalog(geometryCatalog).definitions.find(d => d.id === "triangles_bullish")!, "bull");
    const response = chartIndicatorResponseFixture(scope, [bull.computation]);
    const figure = response.instances[0]!.triangles![0]!;
    expect(() => parseIndicatorResponse(response, scope, [bull.computation])).toThrow();
    figure.quality = 88;
    layer.update([bull], parseIndicatorResponse(response, scope, [bull.computation]));
    const primitive = f.actualCandles.primitives.find(item => item instanceof ChartTrianglePrimitive)!;
    const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.fillText).toHaveBeenCalledWith("5m · 88/100", 10, 55);
    expect(primitive.describe("bull/triangle-a")).toContain("качество 88/100");
    response.instances[0]!.triangles!.push(...[1,2,3].map(i => ({ ...figure, id: `other-${i}` })));
    layer.update([bull], response);
    context.fillText.mockClear(); primitive.draw(target);
    const labelBaselines = context.fillText.mock.calls.map((call: unknown[]) => call[2]);
    expect(new Set(labelBaselines).size).toBe(3);
    expect(context.fillText).toHaveBeenCalledTimes(3);
    expect(primitive.describe("bull/other-3")).toContain("качество 88/100");
    layer.dispose();
  });
  it("does not rebuild a triangle primitive for an unchanged response and clears it when hidden", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const setting = config("triangles", "triangle-1");
    const response = chartIndicatorResponseFixture(scope, [triangleComputation]);
    layer.update([setting], response);
    const primitive = f.actualCandles.primitives.find((item) => item instanceof ChartTrianglePrimitive)!;
    const setTriangles = vi.spyOn(primitive, "setTriangles");
    layer.update([setting], response);
    expect(setTriangles).not.toHaveBeenCalled();
    layer.update([{ ...setting, visible: false }], response);
    expect(setTriangles).toHaveBeenCalledWith([]);
    const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.stroke).not.toHaveBeenCalled(); expect(context.fillText).not.toHaveBeenCalled();
    layer.dispose();
  });
  it("keeps triangle data untouched when only the candle domain is realigned", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const setting = config("triangles", "triangle-1");
    layer.update([setting], chartIndicatorResponseFixture(scope, [triangleComputation]));
    const primitive = f.actualCandles.primitives.find((item) => item instanceof ChartTrianglePrimitive)!;
    const setTriangles = vi.spyOn(primitive, "setTriangles");
    layer.alignDomain();
    expect(setTriangles).not.toHaveBeenCalled();
    layer.dispose();
  });
  it("isolates equal figure ids, styles and visibility by directional instance", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const bull = config("triangles_bullish", "bull"); const bear = config("triangles_bearish", "bear");
    bear.presentation.triangleStyle!.showTouches = false;
    const response = chartIndicatorResponseFixture(scope, [bull.computation, bear.computation]);
    const primitive = f.actualCandles.primitives.find(item => item instanceof ChartTrianglePrimitive)!;
    for (const visible of [true, false]) {
      layer.update([{ ...bull, visible }, bear], response);
      const { target, context } = canvasTarget(); primitive.draw(target);
      expect(context.arc).toHaveBeenCalledTimes(visible ? 4 : 0);
      expect(primitive.describe("bear/triangle-a")).toContain("медвежий");
      if (visible) expect(primitive.describe("bull/triangle-a")).toContain("бычий");
      else expect(primitive.describe("bull/triangle-a")).toBeUndefined();
    }
    layer.dispose();
  });
  it("draws both frozen triangle boundaries on same/lower TF with touches, pole, knowledge marker and tooltip", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const setting = config("triangles", "triangle-1"); const response = chartIndicatorResponseFixture(scope, [triangleComputation]); layer.update([setting], response);
    const primitive = f.actualCandles.primitives.find((item) => item instanceof ChartTrianglePrimitive)!; const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.moveTo.mock.calls).toContainEqual([10, 60]); expect(context.lineTo.mock.calls).toContainEqual([40, 80]);
    expect(context.moveTo.mock.calls).toContainEqual([10, 120]); expect(context.lineTo.mock.calls).toContainEqual([40, 100]);
    expect(context.arc).toHaveBeenCalledTimes(4); expect(context.setLineDash).toHaveBeenCalledWith([4, 3]); expect(context.setLineDash).toHaveBeenCalledWith([2, 2]);
    expect(primitive.hitTest(20, 90)?.externalId).toBe("triangle-1/triangle-a");
    expect(layer.tooltip(scope.from, "triangle-1/triangle-a")).toContain("Треугольник 5m · симметричный, бычий"); expect(layer.tooltip(scope.from, "triangle-1/triangle-a")).toContain("распознан");
    layer.dispose(); expect(f.actualCandles.primitives).toHaveLength(0);
  });
  it.each(["bullish", "bearish", "neutral"] as const)("renders only a directional arrow and actual source-TF label on coarser chart periods: %s", (direction) => {
    const f = fixture(); const next = { time: 61_200, high: 140, low: 60 };
    f.actualCandles.setData([{ time: 57_600, high: 130, low: 80 }, next]);
    const layer = new ChartIndicatorRenderer(f.chart, f.candles, "1h", () => ({ from: 57_600, to: 64_800 }), 0.25, vi.fn(), f.volumes);
    const response = chartIndicatorResponseFixture(scope, [triangleComputation]);
    response.instances[0]!.triangles![0]!.direction = direction;
    layer.update([config("triangles", "triangle-1")], response);
    const primitive = f.actualCandles.primitives.find((item) => item instanceof ChartTrianglePrimitive)!; const { target, context } = canvasTarget(); primitive.draw(target);
    const y = direction === "bearish" ? 152 : 28;
    expect(context.lineTo).not.toHaveBeenCalled();
    expect(context.fillText).toHaveBeenCalledWith(direction === "bullish" ? "▼" : direction === "bearish" ? "▲" : "◆", 10, y);
    expect(context.fillText).toHaveBeenCalledWith("▷ 5m", 10, expect.any(Number));
    const labelY: unknown = context.fillText.mock.calls.find(([text]) => text === "▷ 5m")![2];
    if (typeof labelY !== "number") throw new Error("Missing triangle label coordinate");
    expect((labelY - y) * (direction === "bearish" ? 1 : -1)).toBeGreaterThan((12 + 11) / 2);
    expect(context.textAlign).toBe("center");
    expect(primitive.hitTest(10, y)?.externalId).toBe("triangle-1/triangle-a");
    f.actualCandles.setData([next]); primitive.updateAllViews(); context.fillText.mockClear(); primitive.draw(target);
    expect(context.fillText).not.toHaveBeenCalled();
  });
  it("draws server-only imbalance price rectangles on one chart axis with per-TF widths and four independent side/state styles", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const setting = config("imbalance", "imbalance-1");
    const styles = setting.presentation.imbalanceStyles!;
    styles.bearishOpen.borderColor = "#123"; styles.bearishOpen.fillColor = "#456"; styles.bearishOpen.fillOpacity = 37; styles.bearishOpen.borderOpacity = 83;
    styles.bullishFilled.widths["1w"] = 5;
    const response = chartIndicatorResponseFixture(scope, [imbalanceComputation]);
    response.instances[0]!.imbalanceSegments = [
      { id: "same-zone", timeframe: "1h", direction: "bearish", lower: "110", upper: "120", originalLower: "100", originalUpper: "120", startAt: 59_940, endAt: null },
      { id: "same-zone", timeframe: "1h", direction: "bearish", lower: "100", upper: "110", originalLower: "100", originalUpper: "120", startAt: 59_940, endAt: 60_060 },
      { id: "bull-open", timeframe: "4h", direction: "bullish", lower: "90", upper: "95", originalLower: "90", originalUpper: "95", startAt: 60_060, endAt: null },
      { id: "bull-filled", timeframe: "1w", direction: "bullish", lower: "70", upper: "80", originalLower: "70", originalUpper: "80", startAt: 60_000, endAt: 60_600 },
    ];
    layer.update([setting], response);
    const primitive = f.actualCandles.primitives.find((item) => item instanceof ChartImbalancePrimitive)!;
    const { target, context } = canvasTarget();
    const paints: unknown[] = []; context.stroke.mockImplementation(() => { paints.push([context.fillStyle, context.strokeStyle, context.lineWidth]); });
    primitive.draw(target);
    expect(context.fillRect.mock.calls).toEqual([[-352, 60, 752, 20], [-352, 80, 364, 20], [-1428, 110, 1828, 10], [-60470, 140, 60500, 20]]);
    expect(context.setLineDash.mock.calls).toEqual([[[8, 6]], [[2, 4]], [[12, 9]], [[5, 10]]]);
    expect(paints).toEqual([["rgba(68, 85, 102, 0.37)", "rgba(17, 34, 51, 0.83)", 2], ["rgba(234, 179, 8, 0.1)", "rgba(234, 179, 8, 0.5)", 2],
      ["rgba(34, 197, 94, 0.15)", "rgba(34, 197, 94, 0.6)", 3], ["rgba(56, 189, 248, 0.1)", "rgba(56, 189, 248, 0.5)", 5]]);
    const openId = primitive.hitTest(399, 70)!.externalId; const filledId = primitive.hitTest(10, 90)!.externalId;
    expect(openId).not.toBe(filledId); expect(openId).toBe(`imbalance-1/${imbalanceSegmentKey(response.instances[0]!.imbalanceSegments[0]!)}`);
    expect(primitive.hitTest(13, 90)).toBeNull(); expect(primitive.hitTest(399, 100)).toBeNull();
    expect(layer.tooltip(60_000, openId)).toContain("Имбаланс 1h · медвежий · 110–120");
    expect(layer.tooltip(60_000, filledId)).toContain("перекрыт");
    styles.bearishOpen.visible = false; styles.bullishFilled.visible = false;
    delete styles.bearishFilled.visible;
    layer.update([setting], response);
    const filtered = canvasTarget(); primitive.draw(filtered.target);
    expect(filtered.context.fillRect.mock.calls).toEqual([context.fillRect.mock.calls[1], context.fillRect.mock.calls[2]]);
    expect(primitive.hitTest(399, 70)).toBeNull(); expect(primitive.describe(openId)).toBeUndefined();
    expect(primitive.hitTest(10, 90)?.externalId).toBe(filledId);
    expect(f.actualCandles.setData).not.toHaveBeenCalled(); expect(f.actualChart.addSeries).not.toHaveBeenCalled();
    layer.dispose(); expect(f.actualCandles.primitives).toHaveLength(0);
  });
  it("clips imbalance rectangles on both axes without creating false borders at viewport edges and releases replaced/hidden/detached data", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const setting = config("imbalance", "imbalance-1");
    const response = chartIndicatorResponseFixture({ ...scope, asOf: 80_000 }, [imbalanceComputation]);
    const crossing = { id: "cross", timeframe: "15m" as const, direction: "bearish" as const, lower: "30", upper: "160", originalLower: "30", originalUpper: "160", startAt: 62_100, endAt: 72_000 };
    response.instances[0]!.imbalanceSegments = [crossing, { ...crossing, id: "left", startAt: 50_000, endAt: 58_000 }, { ...crossing, id: "above", lower: "160", upper: "170" }, { ...crossing, id: "right", startAt: 76_000, endAt: 77_000 }];
    layer.update([setting], response);
    const primitive = f.actualCandles.primitives.find((item) => item instanceof ChartImbalancePrimitive)!;
    const projectPrice = vi.spyOn(f.actualCandles, "priceToCoordinate");
    const first = canvasTarget(); primitive.draw(first.target);
    expect(projectPrice).toHaveBeenCalledTimes(4); // Only the two time-overlapping zones need vertical projection.
    expect(first.context.clip).toHaveBeenCalledOnce(); expect(first.context.rect.mock.calls).toEqual([[0, 0, 400, 200], [-10, -20, 420, 260]]);
    expect(first.context.fillRect.mock.calls).toEqual([[-10, -20, 420, 260]]);
    expect(primitive.hitTest(399, 199)).not.toBeNull(); expect(primitive.hitTest(401, 199)).toBeNull(); expect(primitive.hitTest(10, -1)).toBeNull();
    f.scale.logicalToCoordinate.mockImplementation((logical) => 20 + logical * 5); primitive.updateAllViews();
    const panned = canvasTarget(); primitive.draw(panned.target); expect(panned.context.fillRect.mock.calls).toContainEqual([10, -20, 210, 260]);
    for (let index = 0; index < 20; index += 1) layer.update([setting], { ...response, instances: [{ ...response.instances[0]!, imbalanceSegments: [] }] });
    const replaced = canvasTarget(); primitive.draw(replaced.target); expect(replaced.context.fillRect).not.toHaveBeenCalled(); expect(primitive.hitTest(20, 100)).toBeNull();
    layer.update([{ ...setting, visible: false }], response); const hidden = canvasTarget(); primitive.draw(hidden.target); expect(hidden.context.fillRect).not.toHaveBeenCalled();
    layer.update([setting], response); layer.dispose(); const detached = canvasTarget(); primitive.draw(detached.target); expect(detached.context.fillRect).not.toHaveBeenCalled(); expect(primitive.describe(`imbalance-1/${imbalanceSegmentKey(crossing)}`)).toBeUndefined();
  });
  it("shades the neutral band and only contiguous out-of-zone segments at exact crossings", () => {
    const f = fixture(); const domain = { from: 60_000, to: 60_360 };
    const series = { priceToCoordinate: (price: number) => 100 - price } as ISeriesApi<"Line">;
    const primitive = new ChartRsiPrimitive(f.chart, series, "1m", () => domain);
    const points = [50, 90, 50, null, 10, 50].map((value, index): IndicatorValue => ({ openAt: 60_000 + index * 60, closeAt: 60_060 + index * 60, availableAt: 60_060 + index * 60, value: value === null ? null : String(value), quality: value === null ? { status: "unavailable", reason: "missing_bucket" } : { status: "ready" } }));
    primitive.setLines([{ points, style: { ...config("rsi-wilder", "one").presentation, oversold: 30, overbought: 70 } }]);
    const { context, target } = canvasTarget(); primitive.drawBackground(target);
    expect(context.fillRect.mock.calls).toEqual([[0, 30, 400, 40], [15, 30, 5, 40], [20, 30, 5, 40], [50, 30, 5, 40]]);
    expect(context.fill).toHaveBeenCalledTimes(2);
  });
  it("interpolates minute ray coordinates on 5m without inserting a timestamp or a series", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => scope, 0.25, vi.fn(), f.volumes);
    const response = chartIndicatorResponseFixture(scope, [pivotComputation]); response.instances[0]!.objects = [{ id: "ray", anchorAt: 60_060, availableAt: 60_180, price: "115.00000001", endedAt: 60_240, endAvailableAt: 60_300, activeAtFrom: false }];
    layer.update([config("pivot-high-ray", "pivot-1")], response);
    const primitive = f.actualCandles.primitives[0] as ChartRayPrimitive;
    const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.moveTo).toHaveBeenCalledWith(12, expect.any(Number)); expect(context.lineTo).toHaveBeenCalledWith(18, expect.any(Number));
    expect(f.scale.logicalToCoordinate.mock.calls.every(([logical]) => Number.isInteger(logical))).toBe(true);
    expect(f.actualChart.addSeries).not.toHaveBeenCalled(); expect(f.actualCandles.setData).not.toHaveBeenCalled(); expect(f.actualCandles.createPriceLine).not.toHaveBeenCalled();
    expect(primitive.hitTest(15, 70)?.externalId).toBe("pivot-1/ray"); expect(primitive.describe("pivot-1/ray")).toContain("подтверждён"); expect(primitive.describe("pivot-1/ray")).toContain("известно");
    layer.dispose(); expect(f.actualCandles.primitives).toHaveLength(0);
  });
  it("draws full-height server RSI-divergence bands with independent colors and hover facts", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "5m", () => ({ from: 60_000, to: 60_360 }), 0.25, vi.fn(), f.volumes);
    const setting = config("rsi-divergence", "divergence-1"); setting.presentation = { ...setting.presentation, bullishColor: "#22c55e", bearishColor: "#ef4444", bullishOpacity: 55, bearishOpacity: 65 };
    const response = chartIndicatorResponseFixture({ ...scope, to: 60_360, asOf: 60_360 }, [divergenceComputation]);
    response.instances[0]!.zones = [
      { id: "bear", direction: "bearish", startAt: 60_000, endAt: 60_120, throughAt: 60_060, price: "120.12345678", rsi: "75.12345678", multiplicity: 2, endReason: "broken", anchor: { priceAt: 60_000, rsiAt: 60_000, price: "118.12345678", rsi: "80.12345678" } },
      { id: "bull", direction: "bullish", startAt: 60_240, endAt: null, throughAt: 60_300, price: "90.12345678", rsi: "30.12345678", multiplicity: 3, endReason: null, anchor: { priceAt: 60_240, rsiAt: 60_240, price: "92.12345678", rsi: "25.12345678" } },
    ];
    layer.update([setting], response);
    const primitive = f.actualCandles.primitives.find(p => p instanceof ChartDivergencePrimitive)!;
    const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.fillRect.mock.calls).toEqual([[10, 0, 4, 200], [18, 0, 2, 200]]);
    expect(context.fillStyle).toBe("rgba(34, 197, 94, 0.55)");
    expect(primitive.hitTest(10, 199)?.externalId).toBe("divergence-1/bear");
    expect(primitive.hitTest(19, 0)?.externalId).toBe("divergence-1/bull");
    expect(primitive.describe("divergence-1/bull")).toContain("кратность 3");
    expect(primitive.describe("divergence-1/bull")).toContain("последнее закрытие");
    layer.dispose(); expect(f.actualCandles.primitives).toHaveLength(0);
  });
  it("uses the true calendar-month fraction and clips open ray geometry to its knowledge horizon", () => {
    const f = fixture(); const origin = Date.UTC(2024, 1, 1) / 1000; const at = Date.UTC(2024, 1, 15, 12) / 1000;
    expect(indicatorTimeCoordinate(f.chart, at, origin, "1M")).toBeCloseTo(15); // 14.5 days / 29 days.
    const primitive = new ChartRayPrimitive(f.chart, f.candles, "5m", () => scope);
    primitive.setRays([{ id: "one/same-id", style: config("pivot-high-ray", "one").presentation, ray: { id: "same-id", anchorAt: 59_700, availableAt: 59_820, price: "115", endedAt: null, endAvailableAt: null, activeAtFrom: true } }]);
    const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.moveTo).toHaveBeenCalledWith(0, 70); expect(context.lineTo).toHaveBeenCalledWith(400, 70);
    expect(context.arc).not.toHaveBeenCalled(); expect(context.fillRect).not.toHaveBeenCalled();
    expect(primitive.hitTest(399, 70)?.externalId).toBe("one/same-id");
  });
  it("draws only contiguous ready RSI runs: no bridge over null, warmup or omitted buckets; width 5 is real Canvas width", () => {
    const f = fixture(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "1m", () => ({ from: 60_000, to: 60_480 }), 0.25, vi.fn(), f.volumes);
    const setting = config("rsi-wilder", "rsi-1"); setting.presentation = { ...setting.presentation, width: 5, lineStyle: "dashed" };
    const response = chartIndicatorResponseFixture({ ...scope, timeframe: "1m", to: 60_480 }, [rsiComputation]);
    const ready = (openAt: number, value: string): IndicatorValue => ({ openAt, closeAt: openAt + 60, availableAt: openAt + 60, value, quality: { status: "ready" } });
    response.instances[0]!.values = [ready(60_000, "20.12345678"), ready(60_060, "21"), { ...ready(60_120, "22"), value: null, quality: { status: "unavailable", reason: "missing_bucket" } }, { ...ready(60_180, "30"), value: null, quality: { status: "warmup", observed: 1, required: 15 } }, ready(60_240, "80"), ready(60_300, "81"), ready(60_420, "60")];
    layer.update([setting], response);
    const primitive = f.added[0]!.primitives[0] as ChartRsiPrimitive;
    const { target, context } = canvasTarget(); primitive.draw(target);
    expect(context.lineTo.mock.calls).toEqual([[20, 79], [60, 19]]); expect(context.lineWidth).toBe(5); expect(context.setLineDash).toHaveBeenCalledWith([20, 15]);
    expect(f.actualChart.addSeries.mock.calls[0]![1]).toMatchObject({ lineVisible: false, pointMarkersVisible: false });
    expect(f.added[0]!.applyOptions.mock.calls.every(([options]) => !("lineWidth" in options))).toBe(true);
    expect(f.added[0]!.setData.mock.calls.at(-1)![0]).toContainEqual({ time: 60_120 });
  });
  it("normalizes immutable RSI strings/status once, not again on every animation draw", () => {
    const f = fixture(); const reads = { quality: 0, value: 0 };
    const points = Array.from({ length: 900 }, (_, index): IndicatorValue => ({
      openAt: 60_000 + index * 60, closeAt: 60_060 + index * 60, availableAt: 60_060 + index * 60,
      get quality() { reads.quality += 1; return { status: "ready" as const }; },
      get value() { reads.value += 1; return "20.12345678"; },
    }));
    const primitive = new ChartRsiPrimitive(f.chart, f.candles as unknown as ISeriesApi<"Line">, "1m", () => ({ from: 60_000, to: 114_000 }));
    primitive.setLines(Array.from({ length: 5 }, (_, index) => ({ points, style: config("rsi-wilder", `rsi-${index}`).presentation })));
    const normalized = { ...reads }; const { target } = canvasTarget();
    primitive.draw(target); primitive.draw(target);
    expect(reads, "draw must not reread raw status/decimal strings for all 5 × 900 points").toEqual(normalized);
    expect(normalized.quality).toBeGreaterThan(0); expect(normalized.value).toBeGreaterThan(0);
    primitive.detached(); const after = canvasTarget(); primitive.draw(after.target); expect(after.context.lineTo).not.toHaveBeenCalled();
  });
  it("clips RSI samples to the current half-open owned domain without joining its excluded endpoints", () => {
    const f = fixture(); let domain: { from: number; to: number } | undefined = { from: 60_060, to: 60_240 };
    const ready = (openAt: number, value: string): IndicatorValue => ({ openAt, closeAt: openAt + 60, availableAt: openAt + 60, value, quality: { status: "ready" } });
    const points = [ready(60_000, "20"), ready(60_060, "21"), ready(60_120, "22"), ready(60_180, "23"), ready(60_240, "24")];
    const series = { priceToCoordinate: (price: number) => 100 - price } as ISeriesApi<"Line">;
    const primitive = new ChartRsiPrimitive(f.chart, series, "1m", () => domain);
    primitive.setLines([{ points, style: config("rsi-wilder", "one").presentation }]);
    const narrow = canvasTarget(); primitive.draw(narrow.target);
    expect(narrow.context.moveTo.mock.calls).toEqual([[10, 79], [20, 78]]); expect(narrow.context.lineTo.mock.calls).toEqual([[20, 78], [30, 77]]);
    domain = { from: 60_000, to: 60_300 }; f.scale.logicalToCoordinate.mockImplementation((logical) => 50 + logical * 5);
    const expanded = canvasTarget(); primitive.draw(expanded.target);
    expect(expanded.context.moveTo.mock.calls[0]).toEqual([50, 80]); expect(expanded.context.lineTo.mock.calls.at(-1)).toEqual([70, 76]); expect(expanded.context.lineTo).toHaveBeenCalledTimes(4);
    domain = undefined; const absent = canvasTarget(); primitive.draw(absent.target); expect(absent.context.stroke).not.toHaveBeenCalled();
  });
  it("uses one subpath per ready run and reuses data-space paths with fresh pixels and unscaled width/dashes", () => {
    const operations = vi.fn();
    class Matrix { constructor(readonly values: readonly number[]) {} }
    class Path {
      readonly commands: { kind: string; x: number; y: number }[] = [];
      moveTo(x: number, y: number) { operations(); this.commands.push({ kind: "move", x, y }); }
      lineTo(x: number, y: number) { operations(); this.commands.push({ kind: "line", x, y }); }
      addPath(source: Path, matrix: Matrix) {
        const [a, b, c, d, e, f] = matrix.values as [number, number, number, number, number, number];
        this.commands.push(...source.commands.map(({ kind, x, y }) => ({ kind, x: a * x + c * y + e, y: b * x + d * y + f })));
      }
    }
    vi.stubGlobal("Path2D", Path); vi.stubGlobal("DOMMatrix", Matrix);
    try {
      const f = fixture(); let domain = { from: 60_000, to: 60_600 }; let y0 = 100; let yScale = -1;
      const ready = (openAt: number, value: string): IndicatorValue => ({ openAt, closeAt: openAt + 60, availableAt: openAt + 60, value, quality: { status: "ready" } });
      const points: IndicatorValue[] = [ready(59_940, "19"), ready(60_000, "20"), ready(60_060, "21"), ready(60_120, "22"), ready(60_180, "23"),
        { ...ready(60_240, "30"), value: null, quality: { status: "unavailable", reason: "missing_bucket" } },
        { ...ready(60_300, "30"), value: null, quality: { status: "warmup", observed: 1, required: 15 } },
        ready(60_360, "80"), ready(60_420, "81"), ready(60_540, "60"), ready(60_600, "61")];
      const series = { priceToCoordinate: (price: number) => y0 + yScale * price } as ISeriesApi<"Line">;
      const primitive = new ChartRsiPrimitive(f.chart, series, "1m", () => domain);
      const style = { ...config("rsi-wilder", "one").presentation, width: 5, lineStyle: "dashed" as const };
      primitive.setLines([{ points, style }]);
      const first = canvasTarget(); primitive.draw(first.target);
      expect((first.context.stroke.mock.calls[0]![0] as Path).commands).toEqual([
        { kind: "move", x: 10, y: 80 }, { kind: "line", x: 20, y: 79 }, { kind: "line", x: 30, y: 78 }, { kind: "line", x: 40, y: 77 },
        { kind: "move", x: 70, y: 20 }, { kind: "line", x: 80, y: 19 },
        { kind: "move", x: 100, y: 40 },
      ]);
      expect(first.context.moveTo).not.toHaveBeenCalled(); expect(first.context.lineTo).not.toHaveBeenCalled(); expect(operations).toHaveBeenCalledTimes(7);
      f.scale.logicalToCoordinate.mockImplementation((logical) => 50 + logical * 5); y0 = 200; yScale = -2;
      primitive.setLines([{ points, style: { ...style, color: "#abc" } }]); // Same immutable output, presentation-only update.
      const moved = canvasTarget(); primitive.draw(moved.target);
      expect((moved.context.stroke.mock.calls[0]![0] as Path).commands).toEqual([
        { kind: "move", x: 50, y: 160 }, { kind: "line", x: 55, y: 158 }, { kind: "line", x: 60, y: 156 }, { kind: "line", x: 65, y: 154 },
        { kind: "move", x: 80, y: 40 }, { kind: "line", x: 85, y: 38 },
        { kind: "move", x: 95, y: 80 },
      ]);
      expect(operations).toHaveBeenCalledTimes(7); expect(moved.context.lineWidth).toBe(5); expect(moved.context.strokeStyle).toBe("#abc"); expect(moved.context.setLineDash).toHaveBeenCalledWith([20, 15]);
      domain = { from: 60_060, to: 60_540 }; const clipped = canvasTarget(); primitive.draw(clipped.target);
      expect((clipped.context.stroke.mock.calls[0]![0] as Path).commands).toEqual([
        { kind: "move", x: 50, y: 158 }, { kind: "line", x: 55, y: 156 }, { kind: "line", x: 60, y: 154 },
        { kind: "move", x: 75, y: 40 }, { kind: "line", x: 80, y: 38 },
      ]);
      expect(operations).toHaveBeenCalledTimes(12);
      primitive.setLines([]); const cleared = canvasTarget(); primitive.draw(cleared.target); expect(cleared.context.stroke).not.toHaveBeenCalled();
    } finally { vi.unstubAllGlobals(); }
  });
  it("retains exact SVG runs between the owned canvases, with fresh matrices, unscaled styles and half-open clipping", () => {
    const f = fixture(); const slot = svgPane(); let domain: { from: number; to: number } | undefined = { from: 60_000, to: 60_600 }; let y0 = 100; let yScale = -1;
    const series = { getPane: () => ({ getHTMLElement: () => slot.row }), priceToCoordinate: (price: number) => y0 + yScale * price } as unknown as ISeriesApi<"Line">;
    const primitive = new ChartRsiPrimitive(f.chart, series, "1m", () => domain);
    const ready = (openAt: number, value: string): IndicatorValue => ({ openAt, closeAt: openAt + 60, availableAt: openAt + 60, value, quality: { status: "ready" } });
    const points: IndicatorValue[] = [ready(59_940, "19"), ready(60_000, "20.12345678"), ready(60_060, "21"), ready(60_120, "22"), ready(60_180, "23"),
      { ...ready(60_240, "30"), value: null, quality: { status: "unavailable", reason: "missing_bucket" } },
      { ...ready(60_300, "30"), value: null, quality: { status: "warmup", observed: 1, required: 15 } },
      ready(60_360, "80"), ready(60_420, "81"), ready(60_540, "60"), ready(60_600, "61")];
    const style = { ...config("rsi-wilder", "one").presentation, color: "#abc", width: 5, lineStyle: "dashed" as const };
    const sibling = { points: [ready(60_000, "10"), ready(60_060, "11")], style: { ...style, color: "#def", width: 2, lineStyle: "dotted" as const } };
    try {
      primitive.setLines([{ points, style }, sibling]); const first = canvasTarget(); primitive.draw(first.target);
      const svg = slot.host.querySelector<SVGSVGElement>("svg[data-chart-rsi]"); expect(svg).not.toBeNull();
      expect(svg!.previousElementSibling).toBe(slot.base); expect(svg!.nextElementSibling).toBe(slot.top);
      expect(svg!.style.zIndex).toBe("1"); expect(svg!.style.pointerEvents).toBe("none"); expect(svg!.style.overflow).toBe("hidden");
      expect(svg!.getAttribute("width")).toBe("400"); expect(svg!.getAttribute("height")).toBe("200");
      expect(slot.row.cells[0]!.querySelector("svg")).toBeNull(); expect(slot.row.cells[2]!.querySelector("svg")).toBeNull();
      const paths = [...svg!.querySelectorAll("path")]; expect(paths).toHaveLength(2);
      expect(paths[0]!.getAttribute("d")).toBe("M1 20.12345678 L2 21 L3 22 L4 23 M7 80 L8 81 M10 60");
      expect(paths[0]!.getAttribute("transform")).toBe("matrix(10,0,0,-1,0,100)");
      for (const path of paths) {
        expect(path.getAttribute("vector-effect")).toBe("non-scaling-stroke"); expect(path.getAttribute("fill")).toBe("none");
        expect(path.getAttribute("stroke-linecap")).toBe("butt"); expect(path.getAttribute("stroke-linejoin")).toBe("miter");
        expect(path.getAttribute("stroke-miterlimit")).toBe("10"); expect(path.getAttribute("stroke-dashoffset")).toBe("0");
      }
      expect(paths[0]!.getAttribute("stroke")).toBe("#abc"); expect(paths[0]!.getAttribute("stroke-width")).toBe("5"); expect(paths[0]!.getAttribute("stroke-dasharray")).toBe("20 15");
      expect(paths[1]!.getAttribute("d")).toBe("M0 10 L1 11"); expect(paths[1]!.getAttribute("stroke")).toBe("#def"); expect(paths[1]!.getAttribute("stroke-dasharray")).toBe("2 4");
      expect(first.context.stroke).not.toHaveBeenCalled();
      const writes = vi.spyOn(paths[0]!, "setAttribute");
      f.scale.logicalToCoordinate.mockImplementation((logical) => 50 + logical * 5); y0 = 200; yScale = -2;
      primitive.setLines([{ points, style: { ...style, color: "#123" } }, sibling]);
      primitive.draw(canvasTarget({ width: 600, height: 300 }).target);
      expect(slot.host.querySelector("svg")).toBe(svg); expect(svg!.children[0]).toBe(paths[0]); expect(svg!.children[1]).toBe(paths[1]);
      expect(paths[0]!.getAttribute("transform")).toBe("matrix(5,0,0,-2,45,200)"); expect(paths[0]!.getAttribute("stroke")).toBe("#123");
      expect(svg!.getAttribute("width")).toBe("600"); expect(svg!.getAttribute("height")).toBe("300");
      expect(writes.mock.calls.filter(([name]) => name === "d")).toHaveLength(0);
      domain = { from: 60_060, to: 60_540 }; primitive.draw(canvasTarget().target);
      expect(paths[0]!.getAttribute("d")).toBe("M2 21 L3 22 L4 23 M7 80 L8 81"); expect(paths[1]!.getAttribute("d")).toBe("M1 11");
      expect(writes.mock.calls.filter(([name]) => name === "d")).toHaveLength(1);
      primitive.setLines([{ points: [ready(60_060, "30")], style }]);
      expect(svg!.isConnected).toBe(false); expect(svg!.childElementCount).toBe(0); expect(slot.host.querySelector("svg")).toBeNull();
      primitive.draw(canvasTarget().target); expect(slot.host.querySelector("path")!.getAttribute("d")).toBe("M0 30");
      domain = undefined; primitive.draw(canvasTarget().target); expect(slot.host.querySelector("svg")).toBeNull();
    } finally { primitive.detached(); slot.table.remove(); }
  });
  it("reuses one root and at most eight paths, removes obsolete nodes on replacement/empty output, and releases everything on detach", () => {
    const f = fixture(); const slot = svgPane();
    const series = { getPane: () => ({ getHTMLElement: () => slot.row }), priceToCoordinate: (price: number) => 100 - price } as unknown as ISeriesApi<"Line">;
    const primitive = new ChartRsiPrimitive(f.chart, series, "1m", () => ({ from: 60_000, to: 60_120 }));
    const points: IndicatorValue[] = [{ openAt: 60_000, closeAt: 60_060, availableAt: 60_060, value: "20", quality: { status: "ready" } }];
    const lines = Array.from({ length: 8 }, (_, index) => ({ points, style: { ...config("rsi-wilder", `rsi-${index}`).presentation, width: index % 5 + 1 } }));
    try {
      primitive.setLines(lines); primitive.draw(canvasTarget().target);
      const svg = slot.host.querySelector("svg")!; expect(svg).not.toBeNull(); const paths = [...svg.children]; expect(paths).toHaveLength(8);
      for (let index = 0; index < 10; index += 1) { primitive.setLines(lines); primitive.draw(canvasTarget().target); }
      expect(slot.host.querySelectorAll("svg")).toHaveLength(1); expect([...svg.children]).toEqual(paths);
      for (const [index, path] of paths.entries()) { expect(path.getAttribute("d")).toBe("M0 20"); expect(path.getAttribute("stroke-width")).toBe(String(index % 5 + 1)); expect(path.getAttribute("stroke-dasharray")).toBe("none"); }
      primitive.setLines(lines.slice(0, 3)); expect(svg.childElementCount).toBe(0); expect(svg.isConnected).toBe(false);
      primitive.draw(canvasTarget().target); expect(slot.host.querySelectorAll("path")).toHaveLength(3);
      const active = slot.host.querySelector("svg")!; primitive.setLines([]); expect(active.childElementCount).toBe(0); expect(active.isConnected).toBe(false);
      primitive.setLines(lines); primitive.draw(canvasTarget().target); const last = slot.host.querySelector("svg")!;
      primitive.detached(); expect(last.childElementCount).toBe(0); expect(last.isConnected).toBe(false);
      primitive.draw(canvasTarget().target); expect(slot.host.querySelector("svg")).toBeNull();
    } finally { primitive.detached(); slot.table.remove(); }
  });
  it("fails closed to accepted Path2D on an unsupported central cell or detached pane, never choosing an axis as the overlay slot", () => {
    const f = fixture(); const slot = svgPane(); const submissions = vi.fn();
    class Path { moveTo() { /* Geometry is verified by the accepted fallback test above. */ } lineTo() { /* No pixel submission in this stub. */ } addPath() { submissions(); } }
    class Matrix {}
    vi.stubGlobal("Path2D", Path); vi.stubGlobal("DOMMatrix", Matrix);
    const series = { getPane: () => ({ getHTMLElement: () => slot.row }), priceToCoordinate: (price: number) => 100 - price } as unknown as ISeriesApi<"Line">;
    const primitive = new ChartRsiPrimitive(f.chart, series, "1m", () => ({ from: 60_000, to: 60_120 }));
    const points: IndicatorValue[] = [0, 1].map((index) => ({ openAt: 60_000 + 60 * index, closeAt: 60_060 + 60 * index, availableAt: 60_060 + 60 * index, value: "20", quality: { status: "ready" } }));
    try {
      primitive.setLines([{ points, style: config("rsi-wilder", "one").presentation }]); primitive.draw(canvasTarget().target);
      const svg = slot.host.querySelector("svg")!; expect(svg).not.toBeNull(); expect(submissions).not.toHaveBeenCalled();
      slot.top.style.zIndex = "3"; const fallback = canvasTarget(); primitive.draw(fallback.target);
      expect(fallback.context.stroke).toHaveBeenCalledWith(expect.any(Path)); expect(submissions).toHaveBeenCalledOnce();
      expect(svg.isConnected).toBe(false); expect(svg.childElementCount).toBe(0); expect(slot.row.querySelector("svg")).toBeNull();
      slot.top.style.zIndex = "2"; primitive.draw(canvasTarget().target); const restored = slot.host.querySelector("svg")!; expect(restored).not.toBeNull();
      slot.table.remove(); const detached = canvasTarget(); primitive.draw(detached.target);
      expect(detached.context.stroke).toHaveBeenCalledWith(expect.any(Path)); expect(restored.childElementCount).toBe(0); expect(restored.parentElement).toBeNull();
    } finally { primitive.detached(); slot.table.remove(); vi.unstubAllGlobals(); }
  });
  it.each(["hide", "dispose"] as const)("explicitly detaches the owned SVG before native series removal on %s", (action) => {
    const f = fixture(); const slot = svgPane(); const domain = { from: 60_000, to: 60_120 };
    const layer = new ChartIndicatorRenderer(f.chart, f.candles, "1m", () => domain, 0.25, vi.fn(), f.volumes);
    const setting = config("rsi-wilder", "rsi-1"); const response = chartIndicatorResponseFixture({ ...scope, timeframe: "1m", ...domain }, [setting.computation]);
    try {
      layer.update([setting], response); const native = f.added[0]!;
      Object.assign(native, { getPane: () => ({ getHTMLElement: () => slot.row }) });
      const primitive = native.primitives[0] as ChartRsiPrimitive; primitive.draw(canvasTarget().target);
      const svg = slot.host.querySelector("svg")!; expect(svg).not.toBeNull();
      if (action === "hide") layer.update([{ ...setting, visible: false }], response); else layer.dispose();
      expect(svg.parentElement).toBeNull(); expect(svg.childElementCount).toBe(0); expect(native.primitives).toHaveLength(0);
      primitive.draw(canvasTarget().target); expect(slot.host.querySelector("svg")).toBeNull();
    } finally { layer.dispose(); slot.table.remove(); }
  });
  it.each(["warmup", "unavailable"] as const)("keeps a ready RSI visible when the first scale carrier is %s", (status) => {
    const f = fixture(); const domain = { from: 60_000, to: 60_120 };
    const layer = new ChartIndicatorRenderer(f.chart, f.candles, "1m", () => domain, 0.25, vi.fn(), f.volumes);
    const first = config("rsi-wilder", "first"); const second = config("rsi-wilder", "second");
    const response = chartIndicatorResponseFixture({ ...scope, timeframe: "1m", ...domain }, [first.computation, second.computation]);
    const quality = status === "warmup" ? { status, observed: 1, required: 15 } : { status, reason: "source_unavailable" };
    response.instances[0]!.quality = quality;
    response.instances[0]!.values = response.instances[0]!.values.map((point) => ({ ...point, value: null, quality }));
    layer.update([first, second], response);
    const { target, context } = canvasTarget(); (f.added[0]!.primitives[0] as ChartRsiPrimitive).draw(target);
    expect(f.added[0]!.setData.mock.calls.at(-1)![0]).toContainEqual({ time: 60_000, value: 20.12345678 });
    expect(context.lineTo).toHaveBeenCalledOnce(); expect(context.lineTo.mock.calls[0]![0]).toBe(20);
    const slot = svgPane(); Object.assign(f.added[0]!, { getPane: () => ({ getHTMLElement: () => slot.row }) });
    try {
      const svgDraw = canvasTarget(); (f.added[0]!.primitives[0] as ChartRsiPrimitive).draw(svgDraw.target);
      const paths = slot.host.querySelectorAll("path"); expect(paths).toHaveLength(2);
      expect(paths[0]!.getAttribute("d")).toBe(""); expect(paths[1]!.getAttribute("d")).toContain("M0 20.12345678 L1 20.12345678");
      expect(svgDraw.context.stroke).not.toHaveBeenCalled();
      layer.dispose(); expect(slot.host.querySelector("svg")).toBeNull();
    } finally { layer.dispose(); slot.table.remove(); }
  });
  it("orders price / RSI / volume, holds volume at 10%, commits one bounded final ratio and survives automatic pane deletion", () => {
    const f = fixture(); const ratio = vi.fn(); const layer = new ChartIndicatorRenderer(f.chart, f.candles, "1m", () => scope, 0.25, ratio, f.volumes);
    const setting = config("rsi-wilder", "rsi-1"); layer.update([setting], undefined);
    expect(f.added[0]!.createPriceLine).toHaveBeenCalledWith(expect.objectContaining({ price: 50 }));
    expect(f.panes.map((pane) => pane.name)).toEqual(["price", "rsi", "volume"]); expect(f.panes.map((pane) => pane.factor)).toEqual([0.675, 0.225, 0.1]);
    layer.beginResize(); f.panes[0]!.height = 200; f.panes[1]!.height = 600;
    expect(ratio).not.toHaveBeenCalled(); layer.finishResize(); layer.finishResize(); expect(ratio).toHaveBeenCalledExactlyOnceWith(0.5); expect(f.panes[2]!.factor).toBe(0.1);
    const second = config("rsi-wilder", "rsi-2"); layer.update([setting, second], undefined); expect(f.panes).toHaveLength(3); expect(f.actualChart.addSeries).toHaveBeenCalledTimes(1); expect(f.added).toHaveLength(1);
    layer.update([second], undefined); expect(f.panes).toHaveLength(3);
    layer.update([], undefined); expect(f.panes.map((pane) => pane.name)).toEqual(["price", "volume"]); expect(f.panes.map((pane) => pane.factor)).toEqual([9, 1]);
    layer.update([second], undefined); expect(f.panes.map((pane) => pane.name)).toEqual(["price", "rsi", "volume"]); layer.dispose(); expect(f.added).toHaveLength(0);
  });
});
