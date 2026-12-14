import type { IChartApi, IPrimitivePaneRenderer, ISeriesApi, ISeriesPrimitive, Logical, PrimitiveHoveredItem, SeriesAttachedParameter } from "lightweight-charts";
import type { ChartRange, ChartTimeframe } from "./chart-api";
import { logicalAtTime } from "./chart-navigation";
import type { ChartDrawing } from "./chart-workspace";

export interface ChartDrawingDraft {
  kind: Exclude<ChartDrawing["kind"], "horizontal">;
  color: string;
  anchor: ChartDrawing["points"][number];
  pointer: ChartDrawing["points"][number];
}

interface PixelPoint { x: number; y: number }
interface DrawingGeometry { drawing: ChartDrawing; points: PixelPoint[] }

function segmentDistance(x: number, y: number, start: PixelPoint, end: PixelPoint): number {
  const dx = end.x - start.x; const dy = end.y - start.y; const length = dx * dx + dy * dy;
  if (length === 0) return Math.hypot(x - start.x, y - start.y);
  const position = Math.max(0, Math.min(1, ((x - start.x) * dx + (y - start.y) * dy) / length));
  return Math.hypot(x - (start.x + position * dx), y - (start.y + position * dy));
}

function rayEnd(start: PixelPoint, through: PixelPoint, width: number): PixelPoint {
  const dx = through.x - start.x; const dy = through.y - start.y;
  if (Math.abs(dx) < 0.000001) return { x: start.x, y: through.y >= start.y ? Number.MAX_SAFE_INTEGER : Number.MIN_SAFE_INTEGER };
  const x = dx > 0 ? width : 0; return { x, y: start.y + (x - start.x) * dy / dx };
}

function rectangleEdges(points: PixelPoint[]): [PixelPoint, PixelPoint][] {
  const [a, b] = points; if (!a || !b) return [];
  const c = { x: a.x, y: b.y }; const d = { x: b.x, y: a.y };
  return [[a, c], [c, b], [b, d], [d, a]];
}

/** One replaceable coordinate layer. Drawings stay in UTC/price space; the primitive owns only
 * a disposable pixel snapshot and recomputes it whenever the chart updates its views. */
export class ChartDrawingsPrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private requestUpdate: (() => void) | undefined;
  private geometry: DrawingGeometry[] | undefined;
  private active = true;
  private draft: ChartDrawingDraft | undefined;
  private readonly views = [{ renderer: () => this, zOrder: () => "top" as const }];

  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe,
    private readonly domain: () => ChartRange | undefined, private drawings: readonly ChartDrawing[]) {}

  attached({ requestUpdate }: SeriesAttachedParameter): void { this.active = true; this.requestUpdate = requestUpdate; }
  detached(): void { this.active = false; this.requestUpdate = undefined; this.geometry = undefined; this.drawings = []; this.draft = undefined; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setDrawings(drawings: readonly ChartDrawing[]): void { if (!this.active) return; this.drawings = drawings.map((drawing) => ({ ...drawing, points: drawing.points.map((point) => ({ ...point })) })); this.invalidate(); }
  setDraft(draft: ChartDrawingDraft | undefined): void { if (!this.active) return; this.draft = draft ? { ...draft, anchor: { ...draft.anchor }, pointer: { ...draft.pointer } } : undefined; this.invalidate(); }
  private invalidate(): void { this.geometry = undefined; this.requestUpdate?.(); }

  private coordinates(): DrawingGeometry[] {
    if (!this.active) return [];
    if (this.geometry) return this.geometry;
    const domain = this.domain(); this.geometry = []; if (!domain) return this.geometry;
    const scale = this.chart.timeScale(); const x0 = scale.logicalToCoordinate(0 as Logical); const x1 = scale.logicalToCoordinate(1 as Logical);
    if (x0 === null || x1 === null) return this.geometry;
    const point = ({ time, price }: ChartDrawing["points"][number]): PixelPoint | undefined => {
      const y = this.candles.priceToCoordinate(price); if (y === null) return;
      return { x: x0 + (x1 - x0) * logicalAtTime(time, domain.from, this.timeframe), y };
    };
    const source = this.draft
      ? [...this.drawings, { id: "preview", kind: this.draft.kind, color: this.draft.color, points: [this.draft.anchor, this.draft.pointer] } satisfies ChartDrawing]
      : this.drawings;
    for (const drawing of source) {
      const points = drawing.points.map(point);
      if (points.some((value) => value === undefined)) continue;
      this.geometry.push({ drawing, points: points as PixelPoint[] });
    }
    return this.geometry;
  }

  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const geometry = this.coordinates(); if (!geometry.length) return;
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      for (const item of geometry) {
        const [start, end] = item.points; if (!start) continue;
        context.strokeStyle = item.drawing.color; context.fillStyle = item.drawing.color; context.lineWidth = item.drawing.id === "preview" ? 1 : 2;
        context.setLineDash(item.drawing.id === "preview" ? [6, 4] : []);
        context.beginPath();
        if (item.drawing.kind === "horizontal") { context.moveTo(0, start.y); context.lineTo(mediaSize.width, start.y); context.stroke(); continue; }
        if (!end) continue;
        if (item.drawing.kind === "rectangle") {
          const left = Math.min(start.x, end.x); const top = Math.min(start.y, end.y); const width = Math.abs(end.x - start.x); const height = Math.abs(end.y - start.y);
          context.globalAlpha = item.drawing.id === "preview" ? 0.08 : 0.12; context.fillRect(left, top, width, height); context.globalAlpha = 1;
          context.strokeRect(left, top, width, height); continue;
        }
        const targetPoint = item.drawing.kind === "ray" ? rayEnd(start, end, mediaSize.width) : end;
        context.moveTo(start.x, start.y); context.lineTo(targetPoint.x, targetPoint.y); context.stroke();
      }
      context.restore();
    });
  }

  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    let nearest: DrawingGeometry | undefined; let nearestDistance = 7;
    const width = this.chart.timeScale().width();
    for (const item of this.coordinates()) {
      if (item.drawing.id === "preview") continue;
      const [start, end] = item.points; if (!start) continue;
      let distance = Number.POSITIVE_INFINITY;
      if (item.drawing.kind === "horizontal") distance = Math.abs(y - start.y);
      else if (end && item.drawing.kind === "rectangle") distance = Math.min(...rectangleEdges(item.points).map(([a, b]) => segmentDistance(x, y, a, b)));
      else if (end) distance = segmentDistance(x, y, start, item.drawing.kind === "ray" ? rayEnd(start, end, width) : end);
      if (distance < nearestDistance) { nearest = item; nearestDistance = distance; }
    }
    return nearest ? { externalId: `drawing:${nearest.drawing.id}`, zOrder: "top", distance: nearestDistance, cursorStyle: "pointer" } : null;
  }
}
