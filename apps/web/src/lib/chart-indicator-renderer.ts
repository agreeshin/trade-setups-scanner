import { LineSeries, LineStyle, version, type IChartApi, type IPriceLine, type IPrimitivePaneRenderer, type ISeriesApi, type ISeriesPrimitive, type Logical, type PrimitiveHoveredItem, type SeriesAttachedParameter, type UTCTimestamp } from "lightweight-charts";
import { bucketAt, shiftBucket, type ChartRange, type ChartTimeframe } from "./chart-api";
import { TRIANGLE_TIMEFRAMES, computationKey, defaultImbalanceStyles, defaultTriangleStyle, imbalanceSegmentKey, indicatorLineDash, indicatorName, isTriangleId, qualityLabel, type ChartIndicator, type ImbalanceStyle, type IndicatorDivergence, type IndicatorImbalanceSegment, type IndicatorPresentation, type IndicatorRay, type IndicatorResponse, type IndicatorResult, type IndicatorTriangle, type IndicatorValue, type TrianglePresentation } from "./chart-indicators";
import { logicalAtTime } from "./chart-navigation";
import { formatUnix } from "./datetime-format";

export const clampIndicatorRatio = (ratio: number): number => Math.max(0.15, Math.min(0.5, Number.isFinite(ratio) ? ratio : 0.25));
const lineStyle = (style: IndicatorPresentation["lineStyle"]): LineStyle => style === "dashed" ? LineStyle.Dashed : style === "dotted" ? LineStyle.Dotted : LineStyle.Solid;
function withOpacity(color: string, opacity: number): string {
  const value = color.length === 4 ? [...color.slice(1)].map((part) => part + part).join("") : color.slice(1);
  const [red, green, blue] = [0, 2, 4].map((start) => Number.parseInt(value.slice(start, start + 2), 16));
  return `rgba(${red}, ${green}, ${blue}, ${opacity / 100})`;
}
/** v5.3's public converter requires integer logical positions. Interpolate inside the actual
 * UTC bucket (also for months), never insert ray times into the regular shared series axis. */
function indicatorCoordinateTransform(chart: IChartApi, origin: number, timeframe: ChartTimeframe) {
  const scale = chart.timeScale(); const x0 = scale.logicalToCoordinate(0 as Logical); const x1 = scale.logicalToCoordinate(1 as Logical);
  return x0 === null || x1 === null ? undefined : { spacing: x1 - x0, at: (at: number) => x0 + (x1 - x0) * logicalAtTime(at, origin, timeframe) };
}
export function indicatorTimeCoordinate(chart: IChartApi, at: number, origin: number, timeframe: ChartTimeframe): number | null {
  return indicatorCoordinateTransform(chart, origin, timeframe)?.at(at) ?? null;
}
function dash(context: CanvasRenderingContext2D, style: IndicatorPresentation): void {
  context.strokeStyle = style.color; context.lineWidth = style.width;
  context.setLineDash(indicatorLineDash(style));
}
interface RenderRay { id: string; ray: IndicatorRay; style: IndicatorPresentation; asOf: number }
interface RayGeometry extends RenderRay { left: number; right: number; y: number }
interface RenderDivergence { id: string; zone: IndicatorDivergence; style: ChartIndicator["presentation"] }
interface DivergenceGeometry extends RenderDivergence { left: number; right: number }
interface RenderImbalance { id: string; segment: IndicatorImbalanceSegment; style: ImbalanceStyle }
interface ImbalancePaint { fill: string; stroke: string; width: number; dash: number[] }
interface PreparedImbalance extends RenderImbalance { paint: ImbalancePaint; anchorAt: number }
interface ImbalanceGeometry extends PreparedImbalance { left: number; right: number; top: number; bottom: number }
interface RenderTriangle { id: string; triangle: IndicatorTriangle; style: TrianglePresentation }
interface TriangleGeometry extends RenderTriangle { startX: number; endX: number; upperStartY: number; upperEndY: number; lowerStartY: number; lowerEndY: number; marker?: { x: number; y: number } }

/** Server-owned frozen triangle geometry. Same/lower chart periods show both boundaries;
 * coarser periods show one bounded marker at the temporal center without client detection. */
export class ChartTrianglePrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private triangles: RenderTriangle[] = [];
  private geometry: TriangleGeometry[] | undefined;
  private requestUpdate: (() => void) | undefined;
  private readonly views = [{ renderer: () => this }];
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe, private readonly domain: () => ChartRange | undefined) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.requestUpdate = requestUpdate; }
  detached(): void { this.requestUpdate = undefined; this.triangles = []; this.geometry = undefined; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setTriangles(triangles: RenderTriangle[]): void { this.triangles = triangles; this.geometry = undefined; this.requestUpdate?.(); }
  private coordinates(): TriangleGeometry[] {
    if (this.geometry) return this.geometry;
    if (!this.triangles.length) return [];
    this.geometry = []; const domain = this.domain(); if (!domain) return this.geometry;
    const x = indicatorCoordinateTransform(this.chart, domain.from, this.timeframe); if (!x) return this.geometry;
    const chartRank = TRIANGLE_TIMEFRAMES.indexOf(this.timeframe);
    const bars = new Map<number, { high?: number; low?: number }>();
    for (const bar of this.candles.data() as readonly { time: unknown; high?: number; low?: number }[]) if (typeof bar.time === "number") bars.set(bar.time, bar);
    for (const entry of this.triangles) {
      const triangle = entry.triangle; const values = [triangle.upperStart, triangle.upperEnd, triangle.lowerStart, triangle.lowerEnd].map(Number);
      const ys = values.map((price) => this.candles.priceToCoordinate(price)); if (ys.some((value) => value === null)) continue;
      const geometry: TriangleGeometry = { ...entry, startX: x.at(triangle.startAt), endX: x.at(triangle.endAt), upperStartY: ys[0]!, upperEndY: ys[1]!, lowerStartY: ys[2]!, lowerEndY: ys[3]! };
      if (chartRank > TRIANGLE_TIMEFRAMES.indexOf(triangle.timeframe)) {
        const center = triangle.startAt + Math.floor((triangle.endAt - triangle.startAt) / 2);
        const bucket = bucketAt(center, this.timeframe); const bar = bars.get(bucket);
        const price = triangle.direction === "bearish" ? bar?.low : bar?.high; if (price === undefined) continue;
        const y = this.candles.priceToCoordinate(price); if (y === null) continue;
        geometry.marker = { x: x.at(bucket), y: y + (triangle.direction === "bearish" ? entry.style.arrowSize : -entry.style.arrowSize) };
      }
      this.geometry.push(geometry);
    }
    return this.geometry;
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      const labels: { left: number; right: number; top: number; bottom: number }[] = [];
      const place = (text: string, x: number, y: number, size: number, centered: boolean, sign: number) => {
        const width = context.measureText(text).width;
        const left = centered ? x - width / 2 : x;
        const right = left + width;
        if (right < 0 || left > mediaSize.width) return;
        for (let lane = 0; lane < 3; lane++) {
          const baseline = y + sign * lane * (size + 4);
          const top = baseline - (centered ? size / 2 : size);
          const bottom = top + size;
          if (top < 0 || bottom > mediaSize.height || labels.some(r => left < r.right + 3 && right + 3 > r.left && top < r.bottom + 2 && bottom + 2 > r.top)) continue;
          labels.push({ left, right, top, bottom });
          context.fillText(text, x, baseline);
          break;
        }
      };
      for (const item of this.coordinates()) {
        const { triangle, style } = item;
        const directionStyle = triangle.direction === "bearish"
          ? { color: style.bearishColor, width: style.bearishWidth, lineStyle: style.bearishLineStyle, textColor: style.bearishTextColor }
          : triangle.direction === "bullish"
            ? { color: style.bullishColor, width: style.bullishWidth, lineStyle: style.bullishLineStyle, textColor: style.bullishTextColor }
            : { color: style.neutralArrowColor, width: style.bullishWidth, lineStyle: style.bullishLineStyle, textColor: style.neutralArrowColor };
        const label = triangle.quality === undefined ? triangle.timeframe : `${triangle.timeframe} · ${triangle.quality}/100`;
        if (item.marker) {
          const color = triangle.direction === "bullish" ? style.bullishArrowColor : triangle.direction === "bearish" ? style.bearishArrowColor : style.neutralArrowColor;
          context.fillStyle = color; context.textAlign = "center"; context.textBaseline = "middle"; context.font = `${style.arrowSize}px sans-serif`;
          context.fillText(triangle.direction === "bullish" ? "▼" : triangle.direction === "bearish" ? "▲" : "◆", item.marker.x, item.marker.y);
          const offset = (style.arrowSize + style.textSize) / 2 + 3;
          context.fillStyle = directionStyle.textColor; context.font = `${style.textSize}px sans-serif`;
          const sign = triangle.direction === "bearish" ? 1 : -1;
          place(`▷ ${label}`, item.marker.x, item.marker.y + sign * offset, style.textSize, true, sign); continue;
        }
        if (triangle.quality !== undefined) {
          context.fillStyle = directionStyle.textColor; context.font = `${style.textSize}px sans-serif`;
          context.textAlign = "left"; context.textBaseline = "bottom";
          place(label, item.startX, item.upperStartY - 5, style.textSize, false, -1);
        }
        context.strokeStyle = directionStyle.color; context.lineWidth = directionStyle.width; context.setLineDash(indicatorLineDash({ width: directionStyle.width, lineStyle: directionStyle.lineStyle }));
        context.beginPath(); context.moveTo(item.startX, item.upperStartY); context.lineTo(item.endX, item.upperEndY); context.stroke();
        context.strokeStyle = directionStyle.color; context.lineWidth = directionStyle.width; context.setLineDash(indicatorLineDash({ width: directionStyle.width, lineStyle: directionStyle.lineStyle }));
        context.beginPath(); context.moveTo(item.startX, item.lowerStartY); context.lineTo(item.endX, item.lowerEndY); context.stroke();
        if (style.showTouches) for (const touch of triangle.touches) {
          const y = this.candles.priceToCoordinate(Number(touch.price)); if (y === null) continue;
          context.fillStyle = directionStyle.color; context.beginPath(); context.arc(indicatorTimeCoordinate(this.chart, touch.at, this.domain()!.from, this.timeframe)!, y, 3, 0, Math.PI * 2); context.fill();
        }
        if (style.showPole && triangle.pole) {
          const y0 = this.candles.priceToCoordinate(Number(triangle.pole.startPrice)); const y1 = this.candles.priceToCoordinate(Number(triangle.pole.endPrice));
          if (y0 !== null && y1 !== null) { context.strokeStyle = directionStyle.textColor; context.lineWidth = 1; context.setLineDash([4, 3]); context.beginPath(); context.moveTo(indicatorTimeCoordinate(this.chart, triangle.pole.startAt, this.domain()!.from, this.timeframe)!, y0); context.lineTo(indicatorTimeCoordinate(this.chart, triangle.pole.endAt, this.domain()!.from, this.timeframe)!, y1); context.stroke(); }
        }
        if (style.showAvailableAt) {
          const ratio = (triangle.availableAt - triangle.startAt) / (triangle.endAt - triangle.startAt); const markerX = item.startX + (item.endX - item.startX) * ratio;
          context.strokeStyle = directionStyle.textColor; context.lineWidth = 1; context.setLineDash([2, 2]); context.beginPath(); context.moveTo(markerX, item.upperStartY + (item.upperEndY - item.upperStartY) * ratio); context.lineTo(markerX, item.lowerStartY + (item.lowerEndY - item.lowerStartY) * ratio); context.stroke();
        }
      }
      context.restore();
    });
  }
  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    const item = this.coordinates().findLast((entry) => entry.marker ? Math.hypot(x - entry.marker.x, y - entry.marker.y) <= entry.style.arrowSize
      : x >= Math.min(entry.startX, entry.endX) - 4 && x <= Math.max(entry.startX, entry.endX) + 4 && y >= Math.min(entry.upperStartY, entry.upperEndY, entry.lowerStartY, entry.lowerEndY) - 6 && y <= Math.max(entry.upperStartY, entry.upperEndY, entry.lowerStartY, entry.lowerEndY) + 6);
    return item ? { externalId: item.id, zOrder: "normal", distance: 0, cursorStyle: "crosshair" } : null;
  }
  describe(id: string): string | undefined {
    const item = this.triangles.find((entry) => entry.id === id); if (!item) return undefined;
    const triangle = item.triangle; const kind = triangle.kind === "ascending" ? "восходящий" : triangle.kind === "descending" ? "нисходящий" : "симметричный";
    const direction = triangle.direction === "bullish" ? "бычий" : triangle.direction === "bearish" ? "медвежий" : "нейтральный";
    const state = { active: "активен", breakoutUp: "пробой вверх", breakoutDown: "пробой вниз", invalidated: "разрушен", expired: "истёк" }[triangle.state];
    const quality = triangle.quality === undefined ? "" : ` · качество ${triangle.quality}/100`;
    return `Треугольник ${triangle.timeframe}${quality} · ${kind}, ${direction} · ${state} · сжатие ${triangle.compressionPct}% · касаний ${triangle.touches.length} · флагшток ${triangle.poleRatio} · распознан ${formatUnix(triangle.availableAt)}${triangle.retestAt === null ? "" : ` · ретест ${formatUnix(triangle.retestAt)}`}`;
  }
}

/** Server-owned segment rectangles, one bounded primitive/cache for all timeframes and instances.
 * Clip the original border, not a viewport-sized surrogate (which invents edges while panning). */
export class ChartImbalancePrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private segments: PreparedImbalance[] = [];
  private geometry: ImbalanceGeometry[] | undefined;
  private requestUpdate: (() => void) | undefined;
  private readonly views = [{ renderer: () => this }];
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe, private readonly domain: () => ChartRange | undefined) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.requestUpdate = requestUpdate; }
  detached(): void { this.requestUpdate = undefined; this.segments = []; this.geometry = undefined; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setSegments(segments: RenderImbalance[]): void {
    const paints = new Map<ImbalanceStyle, Map<number, ImbalancePaint>>();
    this.segments = segments.map((entry) => {
      const { style, segment } = entry;
      const width = style.widths[segment.timeframe];
      let widths = paints.get(style);
      if (!widths) { widths = new Map(); paints.set(style, widths); }
      let paint = widths.get(width);
      if (!paint) {
        paint = { fill: withOpacity(style.fillColor, style.fillOpacity), stroke: withOpacity(style.borderColor, style.borderOpacity),
          width, dash: indicatorLineDash({ lineStyle: style.lineStyle, width }) };
        widths.set(width, paint);
      }
      // The server timestamps confirmation at C's close; draw from A's open.
      return { ...entry, paint, anchorAt: shiftBucket(segment.startAt, segment.timeframe, -3) };
    });
    this.geometry = undefined; this.requestUpdate?.();
  }
  private coordinates(): ImbalanceGeometry[] {
    if (this.geometry) return this.geometry;
    this.geometry = [];
    const domain = this.domain(); if (!domain) return this.geometry;
    const x = indicatorCoordinateTransform(this.chart, domain.from, this.timeframe); if (!x) return this.geometry;
    const width = this.chart.timeScale().width(); const height = this.chart.panes()[0]!.getHeight();
    for (const entry of this.segments) {
      const right = entry.segment.endAt === null ? width : x.at(entry.segment.endAt);
      if (right <= 0) continue;
      const left = x.at(entry.anchorAt);
      if (right <= left || left >= width) continue;
      const top = this.candles.priceToCoordinate(Number(entry.segment.upper)); const bottom = this.candles.priceToCoordinate(Number(entry.segment.lower));
      if (top === null || bottom === null || bottom <= 0 || top >= height || bottom <= top) continue;
      this.geometry.push({ ...entry, left, right, top, bottom });
    }
    return this.geometry;
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      let previous: ImbalancePaint | undefined;
      for (const item of this.coordinates()) {
        if (previous !== item.paint) {
          previous = item.paint;
          context.fillStyle = previous.fill; context.strokeStyle = previous.stroke;
          context.lineWidth = previous.width; context.setLineDash(previous.dash);
        }
        context.fillRect(item.left, item.top, item.right - item.left, item.bottom - item.top);
        context.beginPath(); context.rect(item.left, item.top, item.right - item.left, item.bottom - item.top); context.stroke();
      }
      context.restore();
    });
  }
  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    if (x < 0 || x > this.chart.timeScale().width() || y < 0 || y > this.chart.panes()[0]!.getHeight()) return null;
    const item = this.coordinates().findLast((item) => x >= item.left && x <= item.right && y >= item.top && y <= item.bottom);
    return item ? { externalId: item.id, zOrder: "normal", distance: 0, cursorStyle: "crosshair" } : null;
  }
  describe(id: string): string | undefined {
    const item = this.segments.find((item) => item.id === id); if (!item) return undefined;
    const zone = item.segment;
    return `Имбаланс ${zone.timeframe} · ${zone.direction === "bearish" ? "медвежий" : "бычий"} · ${zone.lower}–${zone.upper} · исходная зона ${zone.originalLower}–${zone.originalUpper} · ${formatUnix(zone.startAt)} · ${zone.endAt === null ? "открыт, продолжение вправо" : `перекрыт ${formatUnix(zone.endAt)}`}`;
  }
}

/** A single Canvas primitive, not a series per ray: exact minute coordinates never add time points
 * to the candle scale. Geometry/hover caches are replaced, capped by the parsed 32,768-item response. */
export class ChartRayPrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private rays: RenderRay[] = [];
  private geometry: RayGeometry[] | undefined;
  private requestUpdate: (() => void) | undefined;
  private readonly views = [{ renderer: () => this }];
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe, private readonly domain: () => ChartRange | undefined) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.requestUpdate = requestUpdate; }
  detached(): void { this.requestUpdate = undefined; this.rays = []; this.geometry = undefined; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setRays(rays: RenderRay[]): void { this.rays = rays; this.geometry = undefined; this.requestUpdate?.(); }
  private coordinates(): RayGeometry[] {
    if (this.geometry) return this.geometry;
    const domain = this.domain();
    const scale = this.chart.timeScale();
    const width = scale.width(); const height = this.chart.panes()[0]!.getHeight();
    this.geometry = [];
    if (!domain) return this.geometry;
    const x = indicatorCoordinateTransform(this.chart, domain.from, this.timeframe);
    if (!x) return this.geometry;
    for (const entry of this.rays) {
      const anchor = x.at(entry.ray.anchorAt); const end = entry.ray.endedAt === null ? width : x.at(entry.ray.endedAt);
      const y = this.candles.priceToCoordinate(Number(entry.ray.price));
      if (y === null || y < 0 || y > height || end < 0 || anchor > width) continue;
      this.geometry.push({ ...entry, left: Math.max(0, anchor), right: Math.min(width, end), y });
    }
    return this.geometry;
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const geometry = this.coordinates();
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      for (const item of geometry) {
        dash(context, item.style);
        context.beginPath(); context.moveTo(item.left, item.y); context.lineTo(item.right, item.y); context.stroke();
      }
      context.restore();
    });
  }
  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    let nearest: RayGeometry | undefined; let distance = 6;
    for (const item of this.coordinates()) {
      const delta = Math.abs(item.y - y);
      if (x >= item.left - 3 && x <= item.right + 3 && delta < distance) { nearest = item; distance = delta; }
    }
    return nearest ? { externalId: nearest.id, zOrder: "normal", distance, cursorStyle: "crosshair" } : null;
  }
  describe(id: string): string {
    const item = this.rays.find((ray) => ray.id === id);
    if (!item) return "";
    const ray = item.ray;
    return `Экстремум ${ray.price} · вершина ${formatUnix(ray.anchorAt)} · подтверждён ${formatUnix(ray.availableAt)} · ${ray.endedAt === null ? `открыт до горизонта ${formatUnix(item.asOf)}` : `перекрыт ${formatUnix(ray.endedAt)} (известно ${formatUnix(ray.endAvailableAt!)})`}`;
  }
}
export class ChartDivergencePrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private zones: RenderDivergence[] = [];
  private geometry: DivergenceGeometry[] | undefined;
  private requestUpdate: (() => void) | undefined;
  private readonly views = [{ renderer: () => this }];
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe, private readonly domain: () => ChartRange | undefined) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.requestUpdate = requestUpdate; }
  detached(): void { this.requestUpdate = undefined; this.zones = []; this.geometry = undefined; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setZones(zones: RenderDivergence[]): void { this.zones = zones; this.geometry = undefined; this.requestUpdate?.(); }
  private coordinates(): DivergenceGeometry[] {
    if (this.geometry) return this.geometry;
    const domain = this.domain(); const scale = this.chart.timeScale(); const width = scale.width();
    this.geometry = [];
    const x = domain ? indicatorCoordinateTransform(this.chart, domain.from, this.timeframe) : undefined;
    if (!x || !domain) return this.geometry;
    for (const entry of this.zones) {
      const left = x.at(entry.zone.startAt); const end = entry.zone.endAt ?? entry.zone.throughAt;
      const right = x.at(end);
      if (right < 0 || left > width) continue;
      if (right >= left) this.geometry.push({ ...entry, left: Math.max(0, left), right: Math.max(0, Math.min(width, right)) });
    }
    return this.geometry;
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      for (const item of this.coordinates()) {
        context.fillStyle = withOpacity(item.zone.direction === "bullish" ? item.style.bullishColor ?? "#22c55e" : item.style.bearishColor ?? "#ef4444", (item.zone.direction === "bullish" ? item.style.bullishOpacity : item.style.bearishOpacity) ?? 20);
        context.fillRect(item.left, 0, item.right - item.left, mediaSize.height);
      }
      context.restore();
    });
  }
  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    const zone = y >= 0 ? this.coordinates().find((item) => x >= item.left && x <= item.right) : undefined;
    return zone ? { externalId: zone.id, zOrder: "normal", distance: 0, cursorStyle: "crosshair" } : null;
  }
  describe(id: string): string | undefined {
    const entry = this.zones.find((item) => item.id === id); if (!entry) return undefined;
    const end = entry.zone.endAt ? formatUnix(entry.zone.endAt) : `${formatUnix(entry.zone.throughAt)} (последнее закрытие)`;
    const reason = entry.zone.endReason === "midline" ? "выход: мидлайн" : entry.zone.endReason === "broken" ? "выход: слом" : entry.zone.endReason === "gap" ? "выход: разрыв" : "активна";
    return `RSI-дивергенция · ${entry.zone.direction === "bullish" ? "бычья" : "медвежья"} · кратность ${entry.zone.multiplicity} · ${reason} · ${formatUnix(entry.zone.startAt)}–${end} · опоры ${entry.zone.anchor.price}@${formatUnix(entry.zone.anchor.priceAt)}, RSI ${entry.zone.anchor.rsi}@${formatUnix(entry.zone.anchor.rsiAt)}`;
  }
}
interface RsiSample { openAt: number; logical: number; value: number; connected: boolean }
interface RsiLine {
  points: readonly IndicatorValue[]; origin: number; samples: readonly RsiSample[]; style: IndicatorPresentation;
  path?: { from: number; to: number; value: Path2D };
  svgGeometry?: { from: number; to: number; value: string };
}
/** v5.3.0 PaneApi returns a TR, not an overlay slot. Only its central drawing cell
 * owns this exact base/input canvas pair; never search axes or alter engine nodes. */
function rsiSvgSlot(series: ISeriesApi<"Line">, owned: SVGSVGElement | undefined) {
  if (version() !== "5.3.0") return undefined;
  const row = series.getPane?.().getHTMLElement();
  if (!row?.isConnected || row.tagName !== "TR" || row.children.length !== 3 || [...row.children].some((cell) => cell.tagName !== "TD")) return undefined;
  const cell = row.children[1]!; const host = cell.firstElementChild;
  if (cell.children.length !== 1 || !(host instanceof HTMLDivElement) || host.style.position !== "relative" || host.style.overflow !== "hidden") return undefined;
  const children = [...host.children].filter((child) => child !== owned);
  if (children.length !== 2 || children.some((child, index) => !(child instanceof HTMLCanvasElement) || child.style.position !== "absolute" || child.style.zIndex !== String(index + 1) || child.style.left !== "0px" || child.style.top !== "0px")) return undefined;
  return { host, top: children[1]! };
}
function svgAttribute(node: SVGElement, name: string, value: string): void {
  if (node.getAttribute(name) !== value) node.setAttribute(name, value);
}
/** Native v5.3 LineSeries reconnects across whitespace; draw only explicitly contiguous ready
 * points instead. The native invisible series retains the fixed scale and crosshair metadata.
 * At most 8 × 1000 normalized samples own one current-domain SVG geometry each, with one root
 * and <=8 retained paths. Unsupported engine DOM retains the accepted cached Path2D fallback.
 * Replacement/detach releases nodes and old snapshots; no response/transform history is kept. */
export class ChartRsiPrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private lines: readonly RsiLine[] = [];
  private svg: SVGSVGElement | undefined;
  private requestUpdate: (() => void) | undefined;
  private readonly views = [{ renderer: () => this }];
  constructor(private readonly chart: IChartApi, private readonly series: ISeriesApi<"Line">, private readonly timeframe: ChartTimeframe, private readonly domain: () => ChartRange | undefined) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.requestUpdate = requestUpdate; }
  detached(): void { this.removeSvg(); this.lines = []; this.requestUpdate = undefined; }
  paneViews() { return this.views; }
  setLines(lines: readonly { points: readonly IndicatorValue[]; style: IndicatorPresentation }[]): void {
    if (lines.length !== this.lines.length) this.removeSvg();
    this.lines = lines.map(({ points, style }): RsiLine => {
      const cached = this.lines.find((line) => line.points === points);
      if (cached) return { ...cached, style: { ...style } };
      const origin = points[0]?.openAt ?? 0; const samples: RsiSample[] = [];
      let previousClose: number | undefined;
      for (const point of points) {
        const value = point.value;
        if (point.quality.status !== "ready" || value === null) { previousClose = undefined; continue; }
        samples.push({ openAt: point.openAt, logical: logicalAtTime(point.openAt, origin, this.timeframe), value: Number(value), connected: previousClose === point.openAt });
        previousClose = point.closeAt;
      }
      return { points, origin, samples, style: { ...style } };
    });
    this.requestUpdate?.();
  }
  private removeSvg(): void { this.svg?.replaceChildren(); this.svg?.remove(); this.svg = undefined; }
  private svgGeometry(line: RsiLine, domain: ChartRange): string {
    if (line.svgGeometry?.from !== domain.from || line.svgGeometry?.to !== domain.to) {
      const commands: string[] = []; let previous = false;
      for (const point of line.samples) {
        if (point.openAt < domain.from || point.openAt >= domain.to) { previous = false; continue; }
        commands.push(`${previous && point.connected ? "L" : "M"}${point.logical} ${point.value}`); previous = true;
      }
      line.svgGeometry = { from: domain.from, to: domain.to, value: commands.join(" ") };
    }
    return line.svgGeometry.value;
  }
  private drawSvg(domain: ChartRange, x: NonNullable<ReturnType<typeof indicatorCoordinateTransform>>, y0: number, y100: number, width: number, height: number): boolean {
    const slot = this.lines.length > 0 && this.lines.length <= 8 ? rsiSvgSlot(this.series, this.svg) : undefined;
    if (!slot) { this.removeSvg(); return false; }
    if (this.svg?.parentElement !== slot.host) this.removeSvg();
    if (!this.svg) {
      this.svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
      this.svg.setAttribute("data-chart-rsi", "5.3.0"); this.svg.setAttribute("aria-hidden", "true");
      this.svg.style.cssText = "position:absolute;left:0;top:0;z-index:1;pointer-events:none;overflow:hidden";
      slot.host.insertBefore(this.svg, slot.top);
    }
    svgAttribute(this.svg, "width", String(width)); svgAttribute(this.svg, "height", String(height));
    for (const [index, line] of this.lines.entries()) {
      let path = this.svg.children[index] as SVGPathElement | undefined;
      if (!path) {
        path = document.createElementNS("http://www.w3.org/2000/svg", "path");
        for (const [name, value] of Object.entries({ fill: "none", "vector-effect": "non-scaling-stroke", "stroke-linecap": "butt", "stroke-linejoin": "miter", "stroke-miterlimit": "10", "stroke-dashoffset": "0", "pointer-events": "none" })) path.setAttribute(name, value);
        this.svg.append(path);
      }
      svgAttribute(path, "d", this.svgGeometry(line, domain));
      svgAttribute(path, "transform", `matrix(${x.spacing},0,0,${(y100 - y0) / 100},${x.at(line.origin)},${y0})`);
      svgAttribute(path, "stroke", line.style.color); svgAttribute(path, "stroke-width", String(line.style.width));
      svgAttribute(path, "stroke-dasharray", indicatorLineDash(line.style).join(" ") || "none");
    }
    return true;
  }
  private dataPath(line: RsiLine, domain: ChartRange): Path2D | undefined {
    if (typeof Path2D === "undefined" || typeof DOMMatrix === "undefined" || typeof Path2D.prototype.addPath !== "function") return undefined;
    if (line.path?.from !== domain.from || line.path?.to !== domain.to) {
      const path = new Path2D(); let previous: RsiSample | undefined;
      for (const point of line.samples) {
        if (point.openAt < domain.from || point.openAt >= domain.to) { previous = undefined; continue; }
        if (previous && point.connected) path.lineTo(point.logical, point.value);
        else path.moveTo(point.logical, point.value);
        previous = point;
      }
      // Cache data-space runs, including exact gaps and half-open domain clipping.
      // Pixel transforms are always fresh; one path per current line/domain, not a history.
      line.path = { from: domain.from, to: domain.to, value: path };
    }
    return line.path.value;
  }
  drawBackground(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const domain = this.domain(); const line = this.lines[0];
    if (!domain || !line) return;
    const x = indicatorCoordinateTransform(this.chart, domain.from, this.timeframe);
    const y0 = this.series.priceToCoordinate(0); const y100 = this.series.priceToCoordinate(100);
    if (!x || y0 === null || y100 === null) return;
    const y = (value: number) => y0 + (y100 - y0) * value / 100;
    const { oversold, overbought } = line.style;
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      context.fillStyle = "rgba(192, 64, 192, 0.08)";
      context.fillRect(0, y(overbought), mediaSize.width, y(oversold) - y(overbought));
      for (const [level, direction, color] of [[overbought, 1, "rgba(255, 48, 48, 0.16)"], [oversold, -1, "rgba(34, 197, 94, 0.16)"]] as const) {
        context.fillStyle = color; context.beginPath();
        let previous: RsiSample | undefined;
        const offset = x.at(line.origin);
        for (const point of line.samples) {
          if (point.openAt < domain.from || point.openAt >= domain.to) { previous = undefined; continue; }
          if (previous && point.connected) {
            const a = direction * (previous.value - level); const b = direction * (point.value - level);
            if (a > 0 || b > 0) {
              const px = offset + x.spacing * previous.logical; const qx = offset + x.spacing * point.logical;
              const crossing = a === b ? px : px + (qx - px) * a / (a - b);
              const left = a > 0 ? px : crossing; const right = b > 0 ? qx : crossing;
              context.fillRect(left, y(overbought), right - left, y(oversold) - y(overbought));
              context.moveTo(left, y(level)); context.lineTo(left, y(a > 0 ? previous.value : level));
              context.lineTo(right, y(b > 0 ? point.value : level)); context.lineTo(right, y(level));
            }
          }
          previous = point;
        }
        context.fill();
      }
      context.restore();
    });
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const domain = this.domain();
    if (!domain) { this.removeSvg(); return; }
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      const x = indicatorCoordinateTransform(this.chart, domain.from, this.timeframe);
      const y0 = this.series.priceToCoordinate(0); const y100 = this.series.priceToCoordinate(100);
      if (!x || y0 === null || y100 === null) { this.removeSvg(); context.restore(); return; }
      if (this.drawSvg(domain, x, y0, y100, mediaSize.width, mediaSize.height)) { context.restore(); return; }
      for (const line of this.lines) {
        dash(context, line.style);
        const offset = x.at(line.origin); const yScale = (y100 - y0) / 100;
        const data = this.dataPath(line, domain);
        if (data) {
          const path = new Path2D();
          // Transform geometry, not the context: CSS width/dashes stay unscaled even
          // when time and price axes have different or negative scale factors.
          path.addPath(data, new DOMMatrix([x.spacing, 0, 0, yScale, offset, y0]));
          context.stroke(path); continue;
        }
        let previous = false; let previousX = 0; let previousY = 0;
        context.beginPath();
        for (const point of line.samples) {
          if (point.openAt < domain.from || point.openAt >= domain.to) { previous = false; continue; }
          const coordinate = offset + x.spacing * point.logical; const y = y0 + yScale * point.value;
          if (previous && point.connected) { context.moveTo(previousX, previousY); context.lineTo(coordinate, y); }
          previous = true; previousX = coordinate; previousY = y;
        }
        context.stroke();
      }
      context.restore();
    });
  }
}
interface RsiLayer { series: ISeriesApi<"Line">; primitive: ChartRsiPrimitive; levels: IPriceLine[] }
/** One shared engine/time axis owns every lower series and native separator. No mousemove React
 * state. Only a completed separator gesture emits the bounded final ratio; disposal detaches all. */
export class ChartIndicatorRenderer {
  private readonly rays: ChartRayPrimitive;
  private readonly divergences: ChartDivergencePrimitive;
  private readonly imbalances: ChartImbalancePrimitive;
  private readonly triangles: ChartTrianglePrimitive;
  private rsi: RsiLayer | undefined;
  private settings: readonly ChartIndicator[] = [];
  private response: IndicatorResponse | undefined;
  private ratio: number;
  private resizing = false;
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe, private readonly domain: () => ChartRange | undefined, ratio: number, private readonly onRatio: (ratio: number) => void, private readonly volumes: ISeriesApi<"Histogram">) {
    this.ratio = clampIndicatorRatio(ratio);
    this.rays = new ChartRayPrimitive(chart, candles, timeframe, domain); candles.attachPrimitive(this.rays);
    this.divergences = new ChartDivergencePrimitive(chart, candles, timeframe, domain); candles.attachPrimitive(this.divergences);
    this.imbalances = new ChartImbalancePrimitive(chart, candles, timeframe, domain); candles.attachPrimitive(this.imbalances);
    this.triangles = new ChartTrianglePrimitive(chart, candles, timeframe, domain); candles.attachPrimitive(this.triangles);
  }
  update(settings: readonly ChartIndicator[], response: IndicatorResponse | undefined): void {
    this.settings = settings; this.response = response;
    const visibleRsi = settings.filter((item) => item.visible && item.computation.definitionId === "rsi-wilder");
    const hadRsi = this.rsi !== undefined;
    if (!visibleRsi.length) this.removeRsi();
    if (visibleRsi.length && !this.rsi) {
      // PaneApi.moveTo validates against painted widget count, not model panes in v5.3:
      // it throws on a cold TF remount before the first RAF. Model-only public series
      // movement preserves the empty slot and establishes price → RSI → volume synchronously.
      this.chart.panes()[1]!.setPreserveEmptyPane(true);
      this.volumes.moveToPane(2);
      this.volumes.priceScale().applyOptions({ scaleMargins: { top: 0.05, bottom: 0 }, autoScale: true });
      const series = this.chart.addSeries(LineSeries, { lineVisible: false, pointMarkersVisible: false, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false, priceFormat: { type: "price", precision: 1, minMove: 0.1 }, autoscaleInfoProvider: () => ({ priceRange: { minValue: 0, maxValue: 100 } }) }, 1);
      this.chart.panes()[1]!.setPreserveEmptyPane(false);
      series.priceScale().applyOptions({ autoScale: true, scaleMargins: { top: 0.04, bottom: 0.04 }, ticksVisible: true, ensureEdgeTickMarksVisible: true, tickMarkDensity: 2 });
      const primitive = new ChartRsiPrimitive(this.chart, series, this.timeframe, this.domain); series.attachPrimitive(primitive);
      this.rsi = { series, primitive, levels: [] };
    }
    if (this.rsi) {
      const first = visibleRsi[0]!;
      this.rsi.series.applyOptions({ color: first.presentation.color, lineStyle: lineStyle(first.presentation.lineStyle), title: visibleRsi.length === 1 ? `RSI ${first.computation.definitionId === "rsi-wilder" ? first.computation.params.length : ""}` : `RSI ×${visibleRsi.length}` });
      for (const level of this.rsi.levels) this.rsi.series.removePriceLine(level);
      this.rsi.levels = visibleRsi.flatMap((item) => [item.presentation.oversold, item.presentation.overbought].map((price) => this.rsi!.series.createPriceLine({ price, color: item.presentation.color, lineWidth: 1, lineStyle: LineStyle.Dashed, axisLabelVisible: false, title: "" })));
      this.rsi.levels.push(this.rsi.series.createPriceLine({ price: 50, color: "#8b8b95", lineWidth: 1, lineStyle: LineStyle.Solid, axisLabelVisible: false, title: "" }));
    }
    this.chart.applyOptions({ layout: { panes: { enableResize: this.rsi !== undefined } } });
    if (hadRsi !== (this.rsi !== undefined)) this.applyRatio();
    this.renderData();
  }
  private removeRsi(): void {
    if (!this.rsi) return;
    // v5.3 removeSeries does not invoke primitive.detached(); the owner must detach first.
    this.rsi.series.detachPrimitive(this.rsi.primitive);
    this.chart.removeSeries(this.rsi.series); this.rsi = undefined;
  }
  private result(setting: ChartIndicator): IndicatorResult | undefined { return this.response?.instances.find((entry) => computationKey(entry.instance) === computationKey(setting.computation)); }
  /** Align RSI (including whitespace) only to the already-owned candle domain; an indicator
   * response must never extend/reindex the shared engine axis behind the navigation adapter. */
  renderData(): void {
    const domain = this.domain();
    if (this.rsi) {
      const visibleRsi = this.settings.filter((item) => item.visible && item.computation.definitionId === "rsi-wilder");
      // v5.3 priceToCoordinate needs a real series firstValue even with a fixed
      // autoscale provider. A cold first instance must not blank ready siblings.
      const carrier = visibleRsi.map((item) => this.result(item)?.values ?? []).find((values) => values.some((point) => domain && point.openAt >= domain.from && point.openAt < domain.to && point.quality.status === "ready" && point.value !== null)) ?? [];
      this.rsi.series.setData(carrier.filter((point) => domain && point.openAt >= domain.from && point.openAt < domain.to).map((point) => {
        const time = point.openAt as UTCTimestamp;
        return point.value === null ? { time } : { time, value: Number(point.value) };
      }));
      this.rsi.primitive.setLines(visibleRsi.map((item) => ({ points: this.result(item)?.values ?? [], style: item.presentation })));
    }
    const rays: RenderRay[] = [];
    for (const item of this.settings) if (item.visible && item.computation.definitionId === "pivot-high-ray") {
      for (const ray of this.result(item)?.objects ?? []) rays.push({ id: `${item.computation.instanceId}/${ray.id}`, ray, style: item.presentation, asOf: this.response!.scope.asOf });
    }
    this.rays.setRays(rays);
    const zones: RenderDivergence[] = [];
    for (const item of this.settings) if (item.visible && item.computation.definitionId === "rsi-divergence") {
      for (const zone of this.result(item)?.zones ?? []) zones.push({ id: `${item.computation.instanceId}/${zone.id}`, zone, style: item.presentation });
    }
    this.divergences.setZones(zones);
    const segments: RenderImbalance[] = [];
    for (const item of this.settings) if (item.visible && item.computation.definitionId === "imbalance") {
      const styles = item.presentation.imbalanceStyles ?? defaultImbalanceStyles();
      for (const segment of this.result(item)?.imbalanceSegments ?? []) {
        const style = styles[`${segment.direction}${segment.endAt === null ? "Open" : "Filled"}`];
        if (style.visible !== false) segments.push({ id: `${item.computation.instanceId}/${imbalanceSegmentKey(segment)}`, segment, style });
      }
    }
    this.imbalances.setSegments(segments);
    const triangles: RenderTriangle[] = [];
    for (const item of this.settings) if (item.visible && isTriangleId(item.computation.definitionId)) {
      const style = item.presentation.triangleStyle ?? defaultTriangleStyle();
      for (const triangle of this.result(item)?.triangles ?? []) {
        if (triangle.state === "invalidated" ? !style.showInvalidated : triangle.state !== "active" && !style.showCompleted) continue;
        triangles.push({ id: `${item.computation.instanceId}/${triangle.id}`, triangle, style });
      }
    }
    this.triangles.setTriangles(triangles);
  }
  tooltip(at: number, hoveredId: string | undefined): string {
    const labels: string[] = [];
    if (hoveredId) {
      const description = this.rays.describe(hoveredId) || (this.divergences.describe(hoveredId) ?? this.imbalances.describe(hoveredId) ?? this.triangles.describe(hoveredId));
      if (description) labels.push(description);
    }
    for (const item of this.settings) if (item.visible && item.computation.definitionId === "rsi-wilder") {
      const point = this.result(item)?.values.find((value) => value.openAt === at);
      if (point) labels.push(`${indicatorName(item.computation.definitionId)} (${item.computation.params.length}): ${point.value ?? qualityLabel(point.quality)}`);
    }
    return labels.join(" · ");
  }
  setRatio(ratio: number): void { const next = clampIndicatorRatio(ratio); if (Math.abs(next - this.ratio) > 0.0001) { this.ratio = next; this.applyRatio(); } }
  private applyRatio(): void {
    const panes = this.chart.panes();
    panes[0]!.setStretchFactor(this.rsi ? 0.9 * (1 - this.ratio) : 9);
    panes[1]!.setStretchFactor(this.rsi ? 0.9 * this.ratio : 1);
    if (this.rsi) panes[2]!.setStretchFactor(0.1);
  }
  region(clientY: number): "price" | "rsi" | "volume" | "resize" | "blocked-resize" {
    if (!this.rsi) return "price";
    const panes = this.chart.panes();
    const rsi = panes[1]?.getHTMLElement()?.getBoundingClientRect(); const volume = panes[2]?.getHTMLElement()?.getBoundingClientRect();
    if (rsi && Math.abs(clientY - rsi.top) <= 6) return "resize";
    if (volume && Math.abs(clientY - volume.top) <= 6) return "blocked-resize";
    if (volume && clientY >= volume.top) return "volume";
    return rsi && clientY >= rsi.top ? "rsi" : "price";
  }
  beginResize(): void { this.resizing = true; }
  finishResize(): void {
    if (!this.resizing) return;
    this.resizing = false;
    const panes = this.chart.panes();
    if (panes.length < 3) return;
    const total = panes[0]!.getHeight() + panes[1]!.getHeight();
    const next = clampIndicatorRatio(panes[1]!.getHeight() / Math.max(1, total));
    this.ratio = next; this.applyRatio(); this.onRatio(next);
  }
  cancelResize(): void { if (this.resizing) { this.resizing = false; this.applyRatio(); } }
  dispose(): void { this.candles.detachPrimitive(this.rays); this.candles.detachPrimitive(this.divergences); this.candles.detachPrimitive(this.imbalances); this.candles.detachPrimitive(this.triangles); this.removeRsi(); this.settings = []; this.response = undefined; this.resizing = false; }
}
