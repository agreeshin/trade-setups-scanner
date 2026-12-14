import type { IChartApi, IPrimitivePaneRenderer, ISeriesApi, ISeriesPrimitive, Logical, PrimitiveHoveredItem, SeriesAttachedParameter } from "lightweight-charts";
import type { ChartRange, ChartTimeframe } from "./chart-api";
import { logicalAtTime } from "./chart-navigation";
import type { ChartDrawing, ChartDrawingKind } from "./chart-workspace";

interface PixelPoint { x: number; y: number }
interface DrawingGeometry { drawing: ChartDrawing; points: PixelPoint[] }

const HIT_DISTANCE = 7;
const HANDLE_RADIUS = 4;

function segmentDistance(x: number, y: number, start: PixelPoint, end: PixelPoint): number {
  const dx = end.x - start.x; const dy = end.y - start.y; const length = dx * dx + dy * dy;
  if (length === 0) return Math.hypot(x - start.x, y - start.y);
  const position = Math.max(0, Math.min(1, ((x - start.x) * dx + (y - start.y) * dy) / length));
  return Math.hypot(x - (start.x + position * dx), y - (start.y + position * dy));
}
function rectangleEdges(points: PixelPoint[]): [PixelPoint, PixelPoint][] {
  const [a, b] = points; if (!a || !b) return [];
  const c = { x: a.x, y: b.y }; const d = { x: b.x, y: a.y };
  return [[a, c], [c, b], [b, d], [d, a]];
}
function dash(drawing: ChartDrawing): number[] {
  return drawing.lineStyle === "solid" ? [] : drawing.lineStyle === "dashed" ? [4 * drawing.width, 3 * drawing.width] : [drawing.width, 2 * drawing.width];
}
function number(value: number): string { return Number.isFinite(value) ? value.toFixed(8).replace(/\.?0+$/, "") : "—"; }
function percent(value: number, base: number): string { return base === 0 ? "—" : `${(value / Math.abs(base) * 100).toFixed(2)}%`; }
function duration(seconds: number): string {
  const total = Math.round(Math.abs(seconds)); const days = Math.floor(total / 86400); const hours = Math.floor(total % 86400 / 3600); const minutes = Math.floor(total % 3600 / 60);
  return [days ? `${days}д` : "", hours ? `${hours}ч` : "", minutes || (!days && !hours) ? `${minutes}м` : ""].filter(Boolean).join(" ");
}
function isPosition(kind: ChartDrawingKind): kind is "shortPosition" | "longPosition" { return kind === "shortPosition" || kind === "longPosition"; }

/** One replaceable coordinate layer. Drawings stay in UTC/price space; the primitive owns only
 * a disposable pixel snapshot and recomputes it whenever the chart updates its views. */
export class ChartDrawingsPrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private requestUpdate: (() => void) | undefined;
  private geometry: DrawingGeometry[] | undefined;
  private active = true;
  private draft: ChartDrawing | undefined;
  private selectedId: string | null = null;
  private readonly views = [{ renderer: () => this, zOrder: () => "top" as const }];

  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe,
    private readonly domain: () => ChartRange | undefined, private drawings: readonly ChartDrawing[]) {}

  attached({ requestUpdate }: SeriesAttachedParameter): void { this.active = true; this.requestUpdate = requestUpdate; }
  detached(): void { this.active = false; this.requestUpdate = undefined; this.geometry = undefined; this.drawings = []; this.draft = undefined; this.selectedId = null; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setDrawings(drawings: readonly ChartDrawing[]): void { if (!this.active) return; this.drawings = structuredClone(drawings); this.invalidate(); }
  setDraft(draft: ChartDrawing | undefined): void { if (!this.active) return; this.draft = draft ? structuredClone(draft) : undefined; this.invalidate(); }
  setSelected(id: string | null): void { if (!this.active || id === this.selectedId) return; this.selectedId = id; this.requestUpdate?.(); }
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
    for (const drawing of this.draft ? [...this.drawings, this.draft] : this.drawings) {
      const points = drawing.points.map(point); if (points.some((value) => value === undefined)) continue;
      this.geometry.push({ drawing, points: points as PixelPoint[] });
    }
    return this.geometry;
  }

  private drawLabel(context: CanvasRenderingContext2D, text: string, x: number, y: number, color: string): void {
    context.save(); context.font = "11px sans-serif"; context.textBaseline = "bottom"; context.fillStyle = color; context.fillText(text, x + 5, y - 4); context.restore();
  }
  private drawPosition(context: CanvasRenderingContext2D, item: DrawingGeometry): void {
    const [entry, target, stop] = item.points; if (!entry || !target || !stop) return;
    const left = Math.min(entry.x, target.x); const width = Math.abs(target.x - entry.x);
    context.save(); context.globalAlpha = item.drawing.id === "preview" ? 0.1 : 0.18;
    context.fillStyle = item.drawing.targetColor; context.fillRect(left, Math.min(entry.y, target.y), width, Math.abs(target.y - entry.y));
    context.fillStyle = item.drawing.stopColor; context.fillRect(left, Math.min(entry.y, stop.y), width, Math.abs(stop.y - entry.y)); context.restore();
    context.beginPath(); context.moveTo(left, entry.y); context.lineTo(left + width, entry.y); context.stroke();
    context.save(); context.strokeStyle = item.drawing.targetColor; context.beginPath(); context.moveTo(left, target.y); context.lineTo(left + width, target.y); context.stroke();
    context.strokeStyle = item.drawing.stopColor; context.beginPath(); context.moveTo(left, stop.y); context.lineTo(left + width, stop.y); context.stroke(); context.restore();
    const entryPrice = item.drawing.points[0]!.price; const targetDelta = Math.abs(item.drawing.points[1]!.price - entryPrice); const riskDelta = Math.abs(item.drawing.points[2]!.price - entryPrice);
    const ratio = riskDelta === 0 ? "—" : (targetDelta / riskDelta).toFixed(2);
    this.drawLabel(context, `Вход ${number(entryPrice)}`, left, entry.y, item.drawing.color);
    this.drawLabel(context, `Цель ${number(targetDelta)} · ${percent(targetDelta, entryPrice)} · R:R ${ratio}`, left, target.y, item.drawing.targetColor);
    this.drawLabel(context, `Стоп ${number(riskDelta)} · ${percent(riskDelta, entryPrice)}`, left, stop.y, item.drawing.stopColor);
  }
  private drawMeasurement(context: CanvasRenderingContext2D, item: DrawingGeometry): void {
    const [start, end] = item.points; if (!start || !end) return;
    const left = Math.min(start.x, end.x); const top = Math.min(start.y, end.y); const width = Math.abs(end.x - start.x); const height = Math.abs(end.y - start.y);
    context.save(); context.globalAlpha = item.drawing.id === "preview" ? 0.05 : 0.08; context.fillRect(left, top, width, height); context.restore(); context.strokeRect(left, top, width, height);
    if (item.drawing.kind === "priceRange") {
      const delta = item.drawing.points[1]!.price - item.drawing.points[0]!.price;
      this.drawLabel(context, `${delta >= 0 ? "+" : ""}${number(delta)} · ${percent(delta, item.drawing.points[0]!.price)}`, left, top, item.drawing.color);
    } else {
      const seconds = item.drawing.points[1]!.time - item.drawing.points[0]!.time; const domain = this.domain();
      const intervals = domain ? Math.abs(logicalAtTime(item.drawing.points[1]!.time, domain.from, this.timeframe) - logicalAtTime(item.drawing.points[0]!.time, domain.from, this.timeframe)) : 0;
      this.drawLabel(context, `${duration(seconds)} · ${number(intervals)} интервалов`, left, top, item.drawing.color);
    }
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const geometry = this.coordinates(); if (!geometry.length) return;
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      for (const item of geometry) {
        const [start, end] = item.points; if (!start) continue;
        context.strokeStyle = item.drawing.color; context.fillStyle = item.drawing.color; context.lineWidth = item.drawing.width; context.setLineDash(item.drawing.id === "preview" ? [6, 4] : dash(item.drawing));
        if (isPosition(item.drawing.kind)) this.drawPosition(context, item);
        else if (item.drawing.kind === "priceRange" || item.drawing.kind === "dateRange") this.drawMeasurement(context, item);
        else {
          context.beginPath();
          if (item.drawing.kind === "horizontal") { context.moveTo(0, start.y); context.lineTo(mediaSize.width, start.y); context.stroke(); }
          else if (item.drawing.kind === "horizontalRay") { context.moveTo(start.x, start.y); context.lineTo(mediaSize.width, start.y); context.stroke(); }
          else if (end) { context.moveTo(start.x, start.y); context.lineTo(end.x, end.y); context.stroke(); }
        }
        if (item.drawing.id === this.selectedId) {
          context.save(); context.setLineDash([]); context.lineWidth = 2; context.fillStyle = "#ffffff"; context.strokeStyle = item.drawing.color;
          for (const point of item.points) { context.beginPath(); context.arc(point.x, point.y, HANDLE_RADIUS, 0, Math.PI * 2); context.fill(); context.stroke(); }
          context.restore();
        }
      }
      context.restore();
    });
  }

  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    let nearest: { item: DrawingGeometry; distance: number; handle?: number } | undefined;
    for (const item of [...this.coordinates()].reverse()) {
      if (item.drawing.id === "preview") continue;
      if (item.drawing.id === this.selectedId) for (let index = 0; index < item.points.length; index += 1) {
        const point = item.points[index]!; const distance = Math.hypot(x - point.x, y - point.y);
        if (distance < HIT_DISTANCE && (!nearest || distance < nearest.distance)) nearest = { item, distance, handle: index };
      }
      const [start, end, stop] = item.points; if (!start) continue;
      let distance = Number.POSITIVE_INFINITY;
      if (item.drawing.kind === "horizontal") distance = Math.abs(y - start.y);
      else if (item.drawing.kind === "horizontalRay") distance = x >= start.x - HIT_DISTANCE ? Math.abs(y - start.y) : Number.POSITIVE_INFINITY;
      else if (item.drawing.kind === "trend" && end) distance = segmentDistance(x, y, start, end);
      else if ((item.drawing.kind === "priceRange" || item.drawing.kind === "dateRange") && end) distance = Math.min(...rectangleEdges(item.points).map(([a, b]) => segmentDistance(x, y, a, b)));
      else if (isPosition(item.drawing.kind) && end && stop) {
        const left = Math.min(start.x, end.x); const right = Math.max(start.x, end.x);
        distance = Math.min(segmentDistance(x, y, { x: left, y: start.y }, { x: right, y: start.y }), segmentDistance(x, y, { x: left, y: end.y }, { x: right, y: end.y }), segmentDistance(x, y, { x: left, y: stop.y }, { x: right, y: stop.y }));
      }
      if (distance < HIT_DISTANCE && (!nearest || distance < nearest.distance)) nearest = { item, distance };
    }
    if (!nearest) return null;
    const suffix = nearest.handle === undefined ? "" : `:handle:${nearest.handle}`;
    return { externalId: `drawing:${nearest.item.drawing.id}${suffix}`, zOrder: "top", distance: nearest.distance, cursorStyle: nearest.handle === undefined ? "pointer" : "move" };
  }
}
