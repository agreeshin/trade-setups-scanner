import { describe, expect, it, vi } from "vitest";
import type { IChartApi, ISeriesApi, SeriesAttachedParameter } from "lightweight-charts";
import { ChartSavedPositionPrimitive, describeChartSavedPosition, type ChartSavedPosition } from "./chart-saved-position";

const position: ChartSavedPosition = { direction: "short", status: "tp", entryAt: 1030, entryPrice: 100, tpPrice: 86, slPrice: 104, endAt: 1090, closePrice: 86 };
function fixture() {
  const scale = { logicalToCoordinate: (logical: number) => 20 + logical * 10 };
  const chart = { timeScale: () => scale } as unknown as IChartApi;
  const candles = { priceToCoordinate: (value: number) => 200 - value } as ISeriesApi<"Candlestick">;
  const primitive = new ChartSavedPositionPrimitive(chart, candles, "1m", () => ({ from: 1000, to: 1120 }), position, { target: "green", stop: "red", text: "gray" });
  const context = { save: vi.fn(), restore: vi.fn(), beginPath: vi.fn(), rect: vi.fn(), clip: vi.fn(), fillRect: vi.fn(), setLineDash: vi.fn(), moveTo: vi.fn(), lineTo: vi.fn(), stroke: vi.fn(), arc: vi.fn(), fill: vi.fn(), strokeStyle: "", fillStyle: "", lineWidth: 0, globalAlpha: 1 };
  const target = { useMediaCoordinateSpace: (draw: (scope: unknown) => void) => draw({ context, mediaSize: { width: 400, height: 200 } }) } as unknown as Parameters<ChartSavedPositionPrimitive["draw"]>[0];
  return { primitive, context, target };
}

describe("single saved-position primitive", () => {
  it("draws exact fractional-time target/stop zones and the saved close marker without adding a series", () => {
    const f = fixture(); f.primitive.draw(f.target);
    expect(f.context.fillRect).toHaveBeenCalledTimes(2); expect(f.context.moveTo).toHaveBeenCalledWith(25, 114); expect(f.context.lineTo).toHaveBeenCalledWith(35, 114);
    expect(f.context.arc).toHaveBeenCalledWith(35, 114, 4, 0, Math.PI * 2); expect(f.primitive.hitTest(30, 100)?.externalId).toBe("saved-position");
    expect(f.primitive.describe("saved-position")).toContain("закрыта по TP"); expect(describeChartSavedPosition(position)).toContain("SHORT");
  });
  it("recolors one retained object and releases its geometry after detach", () => {
    const f = fixture(); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setColors({ target: "lime", stop: "maroon", text: "white" }); expect(update).toHaveBeenCalledOnce();
    f.primitive.detached(); const after = fixture(); f.primitive.draw(after.target); expect(after.context.fillRect).not.toHaveBeenCalled(); expect(f.primitive.hitTest(30, 100)).toBeNull();
  });
});
