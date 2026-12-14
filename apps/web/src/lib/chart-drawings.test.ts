import { describe, expect, it, vi } from "vitest";
import type { IChartApi, ISeriesApi, SeriesAttachedParameter } from "lightweight-charts";
import { ChartDrawingsPrimitive } from "./chart-drawings";
import type { ChartDrawing } from "./chart-workspace";

const drawings: ChartDrawing[] = [
  { id: "level", kind: "horizontal", points: [{ time: 1060, price: 115 }], color: "#112233" },
  { id: "trend", kind: "trend", points: [{ time: 1060, price: 115 }, { time: 1120, price: 110 }], color: "#223344" },
  { id: "ray", kind: "ray", points: [{ time: 1060, price: 110 }, { time: 1120, price: 108 }], color: "#334455" },
  { id: "zone", kind: "rectangle", points: [{ time: 1060, price: 105 }, { time: 1120, price: 100 }], color: "#445566" },
];

function fixture(initial: readonly ChartDrawing[] = drawings) {
  const scale = { logicalToCoordinate: (logical: number) => 20 + logical * 10, width: () => 400 };
  const chart = { timeScale: () => scale } as unknown as IChartApi;
  const candles = { priceToCoordinate: (price: number) => 200 - price } as ISeriesApi<"Candlestick">;
  const primitive = new ChartDrawingsPrimitive(chart, candles, "5m", () => ({ from: 1000, to: 1600 }), initial);
  const context = { save: vi.fn(), restore: vi.fn(), beginPath: vi.fn(), rect: vi.fn(), clip: vi.fn(), setLineDash: vi.fn(), moveTo: vi.fn(), lineTo: vi.fn(), stroke: vi.fn(), fillRect: vi.fn(), strokeRect: vi.fn(), strokeStyle: "", fillStyle: "", lineWidth: 0, globalAlpha: 1 };
  const target = { useMediaCoordinateSpace: (draw: (scope: unknown) => void) => draw({ context, mediaSize: { width: 400, height: 200 } }) } as unknown as Parameters<ChartDrawingsPrimitive["draw"]>[0];
  return { primitive, context, target };
}

describe("manual chart drawing primitive", () => {
  it("renders all coordinate kinds and extends a ray to the viewport edge", () => {
    const f = fixture(); f.primitive.draw(f.target);
    expect(f.context.moveTo).toHaveBeenCalledWith(0, 85); expect(f.context.lineTo).toHaveBeenCalledWith(400, 85);
    expect(f.context.moveTo).toHaveBeenCalledWith(22, 85); expect(f.context.lineTo).toHaveBeenCalledWith(24, 90);
    expect(f.context.moveTo).toHaveBeenCalledWith(22, 90); expect(f.context.lineTo).toHaveBeenCalledWith(400, 468);
    expect(f.context.fillRect).toHaveBeenCalledWith(22, 95, 2, 5); expect(f.context.strokeRect).toHaveBeenCalledWith(22, 95, 2, 5);
  });

  it("shows a replaceable dashed preview without making it erasable", () => {
    const f = fixture([]); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setDraft({ kind: "trend", color: "#abcdef", anchor: { time: 1060, price: 115 }, pointer: { time: 1120, price: 110 } });
    f.primitive.draw(f.target); expect(update).toHaveBeenCalledOnce(); expect(f.context.setLineDash).toHaveBeenLastCalledWith([6, 4]);
    expect(f.primitive.hitTest(23, 88)).toBeNull();
    f.primitive.setDraft(undefined); const clean = fixture([]); f.primitive.draw(clean.target); expect(clean.context.stroke).not.toHaveBeenCalled();
  });

  it("hit-tests exactly one persisted figure and recomputes after replacement", () => {
    const f = fixture();
    expect(f.primitive.hitTest(200, 85)?.externalId).toBe("drawing:level");
    expect(f.primitive.hitTest(23, 88)?.externalId).toBe("drawing:trend");
    expect(f.primitive.hitTest(23, 96)?.externalId).toBe("drawing:zone");
    f.primitive.setDrawings([drawings[2]!]); expect(f.primitive.hitTest(200, 268)?.externalId).toBe("drawing:ray");
    expect(f.primitive.hitTest(200, 85)).toBeNull();
  });

  it("releases drawings, draft, pixel geometry and callback on detach", () => {
    const f = fixture(); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setDraft({ kind: "rectangle", color: "#abcdef", anchor: { time: 1060, price: 115 }, pointer: { time: 1120, price: 110 } }); f.primitive.draw(f.target);
    f.primitive.detached(); const state = f.primitive as unknown as { drawings: ChartDrawing[]; draft: unknown; geometry: unknown; requestUpdate: unknown };
    expect(state.drawings).toEqual([]); expect(state.draft).toBeUndefined(); expect(state.geometry).toBeUndefined(); expect(state.requestUpdate).toBeUndefined(); expect(f.primitive.hitTest(200, 85)).toBeNull();
  });
});
