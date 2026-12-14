import { describe, expect, it, vi } from "vitest";
import type { IChartApi, ISeriesApi, SeriesAttachedParameter } from "lightweight-charts";
import { ChartDrawingsPrimitive } from "./chart-drawings";
import { defaultDrawingStyle, type ChartDrawing, type ChartDrawingKind } from "./chart-workspace";

const drawing = (id: string, kind: ChartDrawingKind, points: ChartDrawing["points"]): ChartDrawing => ({ id, kind, points, ...defaultDrawingStyle(kind) });
const drawings: ChartDrawing[] = [
  drawing("level", "horizontal", [{ time: 1060, price: 115 }]),
  drawing("right", "horizontalRay", [{ time: 1060, price: 110 }]),
  { ...drawing("trend", "trend", [{ time: 1060, price: 105 }, { time: 1120, price: 100 }]), width: 3, lineStyle: "dotted" },
  drawing("short", "shortPosition", [{ time: 1060, price: 95 }, { time: 1120, price: 85 }, { time: 1060, price: 100 }]),
  drawing("long", "longPosition", [{ time: 1060, price: 80 }, { time: 1120, price: 90 }, { time: 1060, price: 75 }]),
  drawing("price", "priceRange", [{ time: 1060, price: 70 }, { time: 1120, price: 65 }]),
  drawing("date", "dateRange", [{ time: 1060, price: 60 }, { time: 1360, price: 55 }]),
];

function fixture(initial: readonly ChartDrawing[] = drawings) {
  const scale = { logicalToCoordinate: (logical: number) => 20 + logical * 10, width: () => 400 };
  const chart = { timeScale: () => scale } as unknown as IChartApi;
  const candles = { priceToCoordinate: (price: number) => 200 - price } as ISeriesApi<"Candlestick">;
  const primitive = new ChartDrawingsPrimitive(chart, candles, "5m", () => ({ from: 1000, to: 1600 }), initial);
  const context = { save: vi.fn(), restore: vi.fn(), beginPath: vi.fn(), rect: vi.fn(), clip: vi.fn(), setLineDash: vi.fn(), moveTo: vi.fn(), lineTo: vi.fn(), stroke: vi.fn(), fill: vi.fn(), arc: vi.fn(), fillText: vi.fn(), fillRect: vi.fn(), strokeRect: vi.fn(), strokeStyle: "", fillStyle: "", lineWidth: 0, globalAlpha: 1, font: "", textBaseline: "alphabetic" };
  const target = { useMediaCoordinateSpace: (draw: (scope: unknown) => void) => draw({ context, mediaSize: { width: 400, height: 200 } }) } as unknown as Parameters<ChartDrawingsPrimitive["draw"]>[0];
  return { primitive, context, target };
}

describe("manual chart drawing primitive", () => {
  it("renders exactly the seven PRD figures with styles, position zones and measurement labels", () => {
    const f = fixture(); f.primitive.draw(f.target);
    expect(f.context.moveTo).toHaveBeenCalledWith(0, 85); expect(f.context.lineTo).toHaveBeenCalledWith(400, 85);
    expect(f.context.moveTo).toHaveBeenCalledWith(22, 90); expect(f.context.lineTo).toHaveBeenCalledWith(400, 90);
    expect(f.context.moveTo).toHaveBeenCalledWith(22, 95); expect(f.context.lineTo).toHaveBeenCalledWith(24, 100);
    expect(f.context.setLineDash).toHaveBeenCalledWith([3, 6]);
    expect(f.context.fillRect).toHaveBeenCalledWith(22, 105, 2, 10); expect(f.context.fillRect).toHaveBeenCalledWith(22, 100, 2, 5);
    expect(f.context.strokeRect).toHaveBeenCalledWith(22, 130, 2, 5); expect(f.context.strokeRect).toHaveBeenCalledWith(22, 140, 10, 5);
    const labels = f.context.fillText.mock.calls.map(([text]) => String(text));
    expect(labels.some((text) => text.includes("R:R 2.00"))).toBe(true); expect(labels.some((text) => text.includes("%"))).toBe(true); expect(labels.some((text) => text.includes("интервалов"))).toBe(true);
  });

  it("shows replaceable preview and selected anchor handles without making preview selectable", () => {
    const f = fixture([drawings[2]!]); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setDraft({ ...drawing("preview", "priceRange", [{ time: 1060, price: 115 }, { time: 1120, price: 110 }]), lineStyle: "dashed" });
    f.primitive.setSelected("trend"); f.primitive.draw(f.target);
    expect(update).toHaveBeenCalledTimes(2); expect(f.context.setLineDash).toHaveBeenCalledWith([6, 4]); expect(f.context.arc).toHaveBeenCalledTimes(2);
    expect(f.primitive.hitTest(23, 88)).toBeNull();
  });

  it("hit-tests figure bodies, right-only rays and selected handles in topmost order", () => {
    const level = fixture([drawings[0]!]); expect(level.primitive.hitTest(200, 85)?.externalId).toBe("drawing:level");
    const ray = fixture([drawings[1]!]); expect(ray.primitive.hitTest(200, 90)?.externalId).toBe("drawing:right"); expect(ray.primitive.hitTest(10, 90)).toBeNull();
    const trend = fixture([drawings[2]!]); trend.primitive.setSelected("trend"); expect(trend.primitive.hitTest(22, 95)?.externalId).toBe("drawing:trend:handle:0");
    const position = fixture([drawings[3]!]); expect(position.primitive.hitTest(23, 105)?.externalId).toBe("drawing:short");
    const measured = fixture([drawings[5]!]); expect(measured.primitive.hitTest(23, 130)?.externalId).toBe("drawing:price");
  });

  it("releases drawings, draft, selection, pixel geometry and callback on detach", () => {
    const f = fixture(); const update = vi.fn(); f.primitive.attached({ requestUpdate: update } as unknown as SeriesAttachedParameter);
    f.primitive.setDraft(drawing("preview", "trend", [{ time: 1060, price: 115 }, { time: 1120, price: 110 }])); f.primitive.setSelected("trend"); f.primitive.draw(f.target);
    f.primitive.detached(); const state = f.primitive as unknown as { drawings: ChartDrawing[]; draft: unknown; selectedId: unknown; geometry: unknown; requestUpdate: unknown };
    expect(state.drawings).toEqual([]); expect(state.draft).toBeUndefined(); expect(state.selectedId).toBeNull(); expect(state.geometry).toBeUndefined(); expect(state.requestUpdate).toBeUndefined(); expect(f.primitive.hitTest(200, 85)).toBeNull();
  });
});
