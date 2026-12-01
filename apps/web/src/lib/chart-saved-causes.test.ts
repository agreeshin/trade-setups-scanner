import { describe, expect, it, vi } from "vitest";
import type { IChartApi, ISeriesApi, SeriesAttachedParameter } from "lightweight-charts";
import { ChartSavedCausesPrimitive, describeChartSavedCause, parseChartSavedCauses, type ChartSavedCause } from "./chart-saved-causes";
import { chartSetupContextFixture } from "../../test/chart-setup-context-fixture";

const cause: ChartSavedCause = { id: "cause-1", label: "Сохранённый факт", anchorAt: 1060, availableAt: 1180, price: "115.25", indicatorId: "pivot-high-ray", indicatorVersion: 1, end: { at: 1120, price: "110.5" } };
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
});
