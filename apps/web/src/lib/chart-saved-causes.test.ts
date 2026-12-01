import { describe, expect, it, vi } from "vitest";
import type { IChartApi, ISeriesApi, SeriesAttachedParameter } from "lightweight-charts";
import { ChartSavedCausesPrimitive, describeChartSavedCause, matchSavedCausePresentation, parseChartSavedCauses, type ChartSavedCause } from "./chart-saved-causes";
import { chartSetupContextFixture } from "../../test/chart-setup-context-fixture";
import { parseChartSetupContext } from "./chart-setup-context";
import type { ChartIndicator } from "./chart-indicators";

const cause: ChartSavedCause = { id: "cause-1", label: "Сохранённый факт", anchorAt: 1060, availableAt: 1180, price: "115.25", indicatorId: "pivot-high-ray", indicatorVersion: 1, indicatorParams: { leftMinutes: 5, rightMinutes: 5 }, end: { at: 1120, price: "110.5" } };
const personal = (instanceId = "personal:one"): ChartIndicator => ({ computation: { instanceId, definitionId: "pivot-high-ray", version: 1, params: { rightMinutes: 5, leftMinutes: 5 } }, visible: true,
  presentation: { color: "#aBc", width: 4, lineStyle: "dashed", overbought: 70, oversold: 30 } });
function fixture(causes: readonly ChartSavedCause[] = [cause]) {
  const scale = { logicalToCoordinate: (logical: number) => 20 + logical * 10 };
  const chart = { timeScale: () => scale } as unknown as IChartApi;
  const candles = { priceToCoordinate: (value: number) => 200 - value } as ISeriesApi<"Candlestick">;
  const primitive = new ChartSavedCausesPrimitive(chart, candles, "5m", () => ({ from: 1000, to: 1600 }), causes, { line: "green" });
  const context = { save: vi.fn(), restore: vi.fn(), beginPath: vi.fn(), rect: vi.fn(), clip: vi.fn(), setLineDash: vi.fn(), moveTo: vi.fn(), lineTo: vi.fn(), stroke: vi.fn(), arc: vi.fn(), fill: vi.fn(), fillRect: vi.fn(), strokeStyle: "", fillStyle: "", lineWidth: 0 };
  const target = { useMediaCoordinateSpace: (draw: (scope: unknown) => void) => draw({ context, mediaSize: { width: 400, height: 200 } }) } as unknown as Parameters<ChartSavedCausesPrimitive["draw"]>[0];
  return { primitive, context, target };
}

describe("saved cause normalization and one bounded primitive", () => {
  it("keeps exact marker/segment facts, distinguishes availability and preserves empty/unavailable", () => {
    const saved = chartSetupContextFixture(); const marker = parseChartSavedCauses(saved.causes);
    expect(marker).toMatchObject({ status: "available", value: [{ id: "pivot-1", end: null, price: "115.12345678" }] });
    expect(parseChartSavedCauses({ status: "available", value: [] })).toEqual({ status: "available", value: [] });
    expect(parseChartSavedCauses({ status: "unavailable", reason: "not_saved" })).toEqual({ status: "unavailable", reason: "not_saved" });
  });
  it("preserves opaque already-bounded params without interpreting unknown or malformed-for-known-definition facts", () => {
    const params = { length: "0014", extra: { flags: [false, null, "0.00012300"] } }; const saved = chartSetupContextFixture();
    if (saved.causes.status !== "available" || !Array.isArray(saved.causes.value)) throw new Error("fixture");
    const raw = saved.causes.value[0]; if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new Error("fixture");
    for (const id of ["rsi-wilder", "future-opaque"]) {
      const context = parseChartSetupContext({ ...saved, causes: { status: "available", value: [{ ...raw, indicator: { id, version: 1, params } }] } }, saved.setupId);
      const normalized = parseChartSavedCauses(context.causes); if (normalized.status !== "available") throw new Error("expected causes");
      expect(JSON.stringify(normalized.value[0]!.indicatorParams)).toBe(JSON.stringify(params)); expect(normalized.value[0]!.price).toBe("115.12345678");
      expect(matchSavedCausePresentation(normalized.value[0]!, [personal()])).toBeUndefined();
    }
  });
  it("matches exactly one visible typed computation irrespective of object order, instanceId or presentation", () => {
    expect(matchSavedCausePresentation(cause, [personal()])).toEqual({ color: "#aBc", width: 4, lineStyle: "dashed" });
    const hidden = { ...personal("hidden"), visible: false }; expect(matchSavedCausePresentation(cause, [hidden, personal("different-id")])).toEqual({ color: "#aBc", width: 4, lineStyle: "dashed" });
  });
  it.each([1, 14, 10080])("matches the supported RSI v1 length=%i without applying RSI output/panel style to geometry", (length) => {
    const rsi: ChartIndicator = { ...personal(), computation: { instanceId: "rsi:one", definitionId: "rsi-wilder", version: 1, params: { length } } };
    expect(matchSavedCausePresentation({ ...cause, indicatorId: "rsi-wilder", indicatorParams: { length } }, [rsi])).toEqual({ color: "#aBc", width: 4, lineStyle: "dashed" });
  });
  it.each([{ length: 0 }, { length: 10081 }, { length: -1 }, { length: 1.5 }, { length: "1" }, { length: 14, extra: true }])("leaves malformed/out-of-range RSI params neutral even when both layers contain them: %j", (params) => {
    const rsi = { ...personal(), computation: { instanceId: "rsi:one", definitionId: "rsi-wilder", version: 1, params } } as unknown as ChartIndicator;
    expect(matchSavedCausePresentation({ ...cause, indicatorId: "rsi-wilder", indicatorParams: params }, [rsi])).toBeUndefined();
  });
  it.each([
    { indicatorVersion: 2 }, { indicatorId: "future-unknown" }, { indicatorParams: {} }, { indicatorParams: { leftMinutes: "5", rightMinutes: 5 } },
    { indicatorParams: { leftMinutes: 5, rightMinutes: 6 } }, { indicatorParams: { leftMinutes: 5, rightMinutes: 5, extra: true } },
    { indicatorParams: { leftMinutes: 0, rightMinutes: 5 } }, { indicatorParams: { leftMinutes: 10081, rightMinutes: 5 } },
    { indicatorParams: { leftMinutes: 5.5, rightMinutes: 5 } }, { indicatorParams: { leftMinutes: null, rightMinutes: 5 } },
    { indicatorParams: { length: 14 } }, { indicatorId: "rsi-wilder", indicatorParams: { length: 14, extra: true } },
  ])("leaves unknown, mismatched and malformed typed identity neutral: %j", (patch) => {
    expect(matchSavedCausePresentation({ ...cause, ...patch }, [personal()])).toBeUndefined();
  });
  it("keeps zero, hidden-only and ambiguous visible matches neutral rather than selecting one by ID/style", () => {
    expect(matchSavedCausePresentation(cause, [])).toBeUndefined(); expect(matchSavedCausePresentation(cause, [{ ...personal(), visible: false }])).toBeUndefined();
    expect(matchSavedCausePresentation(cause, [personal("first"), { ...personal("second"), presentation: { ...personal().presentation, color: "#def" } }])).toBeUndefined();
    const malformed = { ...personal(), computation: { ...personal().computation, params: { leftMinutes: "5", rightMinutes: 5 } } } as unknown as ChartIndicator;
    expect(matchSavedCausePresentation(cause, [malformed])).toBeUndefined();
  });
  it("draws only exact fractional higher-timeframe endpoints while availability stays metadata", () => {
    const f = fixture(); f.primitive.draw(f.target);
    expect(f.context.moveTo.mock.calls).toEqual([[22, 84.75]]); expect(f.context.lineTo.mock.calls).toEqual([[24, 89.5]]);
    expect(f.context.arc).toHaveBeenCalledWith(22, 84.75, 3, 0, Math.PI * 2); expect(f.context.fillRect).toHaveBeenCalledWith(21.5, 87, 5, 5);
    expect(f.primitive.paneViews()[0]!.zOrder()).toBe("top");
    expect(f.primitive.hitTest(23, 87)?.externalId).toBe("saved-cause:cause-1"); expect(f.primitive.describe("saved-cause:cause-1")).toContain("доступна");
    expect(f.primitive.hitTest(23, 110)).toBeNull();
    expect(describeChartSavedCause(cause)).toContain("pivot-high-ray v1");
  });
  it("keeps a cause without end as one marker and never invents an availability price", () => {
    const f = fixture([{ ...cause, end: null }]); f.primitive.draw(f.target);
    expect(f.context.moveTo).not.toHaveBeenCalled(); expect(f.context.lineTo).not.toHaveBeenCalled(); expect(f.context.fillRect).not.toHaveBeenCalled();
    expect(f.context.arc).toHaveBeenCalledWith(22, 84.75, 3, 0, Math.PI * 2);
  });
  it("recolors one batch and releases raw pixel geometry after detach", () => {
    const f = fixture(); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setColors({ line: "blue" }); expect(update).toHaveBeenCalledOnce();
    f.primitive.detached(); const after = fixture(); f.primitive.draw(after.target); expect(after.context.stroke).not.toHaveBeenCalled(); expect(f.primitive.hitTest(23, 87)).toBeNull();
  });
  it.each(["solid", "dashed", "dotted"] as const)("borrows %s color/width/dash and tooltip provenance, without changing saved bytes or cached endpoints", (lineStyle) => {
    const saved = structuredClone(cause); Object.freeze(saved.indicatorParams); Object.freeze(saved.end); Object.freeze(saved); const bytes = JSON.stringify(saved);
    const f = fixture([saved]); f.primitive.draw(f.target);
    const geometry = () => ({ move: f.context.moveTo.mock.calls.at(-1), line: f.context.lineTo.mock.calls.at(-1), arc: f.context.arc.mock.calls.at(-1), end: f.context.fillRect.mock.calls.at(-1) }); const before = geometry();
    const setting = personal(); setting.presentation.lineStyle = lineStyle; const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setIndicators([setting]); f.primitive.draw(f.target); expect(update).toHaveBeenCalledOnce(); expect(geometry()).toEqual(before); expect(JSON.stringify(saved)).toBe(bytes);
    expect(f.context.strokeStyle).toBe("#aBc"); expect(f.context.fillStyle).toBe("#aBc"); expect(f.context.lineWidth).toBe(4); expect(f.context.setLineDash).toHaveBeenLastCalledWith(lineStyle === "solid" ? [] : lineStyle === "dashed" ? [16, 12] : [4, 8]);
    expect(f.primitive.describe("saved-cause:cause-1")).toContain("текущий пользовательский слой (точное совпадение)"); expect(f.primitive.describe("saved-cause:cause-1")).toContain(describeChartSavedCause(saved));
    setting.presentation.color = "#def"; f.primitive.draw(f.target); expect(f.context.strokeStyle).toBe("#aBc");
    f.primitive.setColors({ line: "blue" }); f.primitive.draw(f.target); expect(f.context.strokeStyle).toBe("#aBc");
    f.primitive.setIndicators([{ ...setting, visible: false }]); f.primitive.draw(f.target); expect(f.context.strokeStyle).toBe("blue"); expect(f.context.lineWidth).toBe(2); expect(f.context.setLineDash).toHaveBeenLastCalledWith([]); expect(geometry()).toEqual(before); expect(f.primitive.describe("saved-cause:cause-1")).toContain("нейтральное оформление");
  });
  it("keeps one marker with borrowed style, without inventing a segment or changing its saved decimal", () => {
    const f = fixture([{ ...cause, price: "0115.2500", end: null }]); f.primitive.setIndicators([personal()]); f.primitive.draw(f.target);
    expect(f.context.moveTo).not.toHaveBeenCalled(); expect(f.context.lineTo).not.toHaveBeenCalled(); expect(f.context.arc).toHaveBeenCalledOnce(); expect(f.context.arc).toHaveBeenCalledWith(22, 84.75, 3, 0, Math.PI * 2); expect(f.primitive.describe("saved-cause:cause-1")).toContain("0115.2500");
  });
  it("bounds replacement presentation state to 64 causes/8 instances and releases raw/geometry/styles/callbacks on detach", () => {
    const causes = Array.from({ length: 64 }, (_, index) => ({ ...cause, id: `cause-${index}` })); const f = fixture(causes); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    for (let index = 0; index < 20; index += 1) f.primitive.setIndicators([personal(`personal-${index}`)]);
    f.primitive.draw(f.target); const state = f.primitive as unknown as { causes: ChartSavedCause[]; geometry: unknown; presentations: Map<string, unknown>; requestUpdate: unknown };
    expect(state.presentations.size).toBe(64); expect(f.context.arc).toHaveBeenCalledTimes(64);
    f.primitive.setIndicators(Array.from({ length: 9 }, (_, index) => personal(String(index)))); expect(state.presentations.size).toBe(0);
    expect(() => fixture([...causes, { ...cause, id: "too-many" }])).toThrow("лимит");
    f.primitive.detached(); expect(state.causes).toEqual([]); expect(state.geometry).toBeUndefined(); expect(state.presentations.size).toBe(0); expect(state.requestUpdate).toBeUndefined(); expect(f.primitive.describe("saved-cause:cause-1")).toBe("");
    update.mockClear(); f.primitive.setIndicators([personal()]); expect(update).not.toHaveBeenCalled(); expect(state.presentations.size).toBe(0);
  });
});
