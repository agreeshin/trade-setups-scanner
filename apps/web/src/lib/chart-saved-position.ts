import type { IChartApi, IPrimitivePaneRenderer, ISeriesApi, ISeriesPrimitive, Logical, PrimitiveHoveredItem, SeriesAttachedParameter } from "lightweight-charts";
import type { ChartRange, ChartTimeframe } from "./chart-api";
import type { SavedSection } from "./chart-setup-context";
import { logicalAtTime } from "./chart-navigation";
import { formatUnix } from "./datetime-format";
import { parseSetupTradeOutcome } from "./setup-outcomes-api";

const MAX_UNIX = 4_102_444_800;
const object = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const unix = (value: number | null): value is number => value !== null && Number.isSafeInteger(value) && value >= 0 && value <= MAX_UNIX;
const price = (value: number | null): value is number => value !== null && Number.isFinite(value) && value >= 0;

export interface ChartSavedPosition {
  direction: "short" | "long";
  status: "tp" | "sl" | "unclosed";
  entryAt: number;
  entryPrice: number;
  tpPrice: number;
  slPrice: number;
  endAt: number;
  closePrice: number | null;
}
export type SavedPositionResult = { status: "available"; value: ChartSavedPosition } | { status: "unavailable"; reason: string };

const unavailable = (reason: string): SavedPositionResult => ({ status: "unavailable", reason });

/** Optional interpretation only. Invalid position geometry never invalidates the saved context. */
export function parseChartSavedPosition(recommendation: SavedSection, outcome: SavedSection): SavedPositionResult {
  if (recommendation.status === "unavailable") return unavailable("сохранённая рекомендация недоступна");
  if (outcome.status === "unavailable") return unavailable("сохранённый исход сделки недоступен");
  if (!object(recommendation.value) || (recommendation.value.direction !== "short" && recommendation.value.direction !== "long")) return unavailable("направление сохранённой рекомендации не поддерживается");
  let saved;
  try { saved = parseSetupTradeOutcome(outcome.value); }
  catch { return unavailable("сохранённый исход сделки имеет неподдерживаемый формат"); }
  if (!saved) return unavailable("сохранённый исход сделки отсутствует");
  if (saved.status === "gate_failed") return unavailable("условие входа не выполнено: фактической позиции нет");
  if (saved.status === "no_data") return unavailable("данных о фактическом входе нет");
  if (!unix(saved.entryTimeUnix) || !unix(saved.observedThroughUnix) || !price(saved.entryPrice) || saved.entryPrice <= 0 || !price(saved.tpPrice) || !price(saved.slPrice)) return unavailable("не сохранены корректные время и ценовые уровни фактического входа");
  const recommendedEntryAt = recommendation.value.recommendedEntryAt;
  if (recommendedEntryAt !== undefined && (typeof recommendedEntryAt !== "number" || !unix(recommendedEntryAt) || recommendedEntryAt !== saved.entryTimeUnix)) return unavailable("сохранённые рекомендация и фактический вход относятся к разному времени");
  const direction = recommendation.value.direction;
  if (direction === "short" ? !(saved.tpPrice < saved.entryPrice && saved.entryPrice < saved.slPrice) : !(saved.slPrice < saved.entryPrice && saved.entryPrice < saved.tpPrice)) return unavailable("сохранённые уровни TP/SL не соответствуют направлению позиции");
  if (saved.status === "unclosed") {
    if (saved.isFinal || saved.closeTimeUnix !== null || saved.closePrice !== null || saved.riskReturn !== null || saved.entryTimeUnix > MAX_UNIX - 60 || saved.observedThroughUnix < saved.entryTimeUnix + 60) return unavailable("сохранённая незакрытая позиция имеет некогерентный горизонт наблюдения");
    return { status: "available", value: { direction, status: saved.status, entryAt: saved.entryTimeUnix, entryPrice: saved.entryPrice, tpPrice: saved.tpPrice, slPrice: saved.slPrice, endAt: saved.observedThroughUnix, closePrice: null } };
  }
  if (!saved.isFinal || !unix(saved.closeTimeUnix) || !price(saved.closePrice) || saved.riskReturn === null || saved.closeTimeUnix < saved.entryTimeUnix || saved.closeTimeUnix > MAX_UNIX - 60 || saved.observedThroughUnix < saved.closeTimeUnix + 60) return unavailable("сохранённая закрытая позиция имеет некогерентный исход");
  const reached = saved.status === "tp"
    ? direction === "short" ? saved.closePrice <= saved.tpPrice : saved.closePrice >= saved.tpPrice
    : direction === "short" ? saved.closePrice >= saved.slPrice : saved.closePrice <= saved.slPrice;
  if (!reached) return unavailable("цена закрытия не подтверждает сохранённый исход позиции");
  return { status: "available", value: { direction, status: saved.status, entryAt: saved.entryTimeUnix, entryPrice: saved.entryPrice, tpPrice: saved.tpPrice, slPrice: saved.slPrice, endAt: saved.closeTimeUnix, closePrice: saved.closePrice } };
}

export function describeChartSavedPosition(position: ChartSavedPosition): string {
  const status = position.status === "unclosed" ? "не закрыта по сохранённому наблюдению" : position.status === "tp" ? "закрыта по TP" : "закрыта по SL";
  const end = position.closePrice === null ? formatUnix(position.endAt) : `${formatUnix(position.endAt)}, цена ${position.closePrice}`;
  return `${position.direction.toUpperCase()} · ${status} · вход ${formatUnix(position.entryAt)}, цена ${position.entryPrice} · TP ${position.tpPrice} · SL ${position.slPrice} · конец ${end}`;
}

export interface SavedPositionColors { target: string; stop: string; text: string }
interface PositionGeometry { left: number; right: number; entryY: number; tpY: number; slY: number; closeY: number | null }

/** One retained position and one replaceable pixel geometry; no series, listeners or history. */
export class ChartSavedPositionPrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private requestUpdate: (() => void) | undefined;
  private geometry: PositionGeometry | undefined;
  private active = true;
  private readonly views = [{ renderer: () => this }];
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe,
    private readonly domain: () => ChartRange | undefined, private readonly position: ChartSavedPosition, private colors: SavedPositionColors) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.active = true; this.requestUpdate = requestUpdate; }
  detached(): void { this.active = false; this.requestUpdate = undefined; this.geometry = undefined; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setColors(colors: SavedPositionColors): void { this.colors = colors; this.geometry = undefined; this.requestUpdate?.(); }
  private coordinates(): PositionGeometry | undefined {
    if (!this.active) return undefined;
    if (this.geometry) return this.geometry;
    const domain = this.domain(); if (!domain) return undefined;
    const scale = this.chart.timeScale(); const x0 = scale.logicalToCoordinate(0 as Logical); const x1 = scale.logicalToCoordinate(1 as Logical);
    if (x0 === null || x1 === null) return undefined;
    const at = (time: number) => x0 + (x1 - x0) * logicalAtTime(time, domain.from, this.timeframe);
    const entryY = this.candles.priceToCoordinate(this.position.entryPrice); const tpY = this.candles.priceToCoordinate(this.position.tpPrice); const slY = this.candles.priceToCoordinate(this.position.slPrice);
    const closeY = this.position.closePrice === null ? null : this.candles.priceToCoordinate(this.position.closePrice);
    if (entryY === null || tpY === null || slY === null || (this.position.closePrice !== null && closeY === null)) return undefined;
    this.geometry = { left: at(this.position.entryAt), right: at(this.position.endAt), entryY, tpY, slY, closeY };
    return this.geometry;
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const geometry = this.coordinates(); if (!geometry) return;
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      const left = Math.max(0, Math.min(geometry.left, geometry.right)); const right = Math.min(mediaSize.width, Math.max(geometry.left, geometry.right));
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      if (right >= left) {
        context.globalAlpha = 0.13; context.fillStyle = this.colors.target; context.fillRect(left, Math.min(geometry.entryY, geometry.tpY), right - left, Math.abs(geometry.entryY - geometry.tpY));
        context.fillStyle = this.colors.stop; context.fillRect(left, Math.min(geometry.entryY, geometry.slY), right - left, Math.abs(geometry.entryY - geometry.slY)); context.globalAlpha = 1;
        for (const [y, color, dash] of [[geometry.tpY, this.colors.target, []], [geometry.slY, this.colors.stop, [5, 3]], [geometry.entryY, this.colors.text, [2, 2]]] as const) {
          context.strokeStyle = color; context.lineWidth = y === geometry.entryY ? 2 : 1; context.setLineDash([...dash]); context.beginPath(); context.moveTo(left, y); context.lineTo(right, y); context.stroke();
        }
      }
      context.fillStyle = this.position.status === "sl" ? this.colors.stop : this.position.status === "tp" ? this.colors.target : this.colors.text;
      context.beginPath(); context.arc(geometry.right, geometry.closeY ?? geometry.entryY, 4, 0, Math.PI * 2); context.fill(); context.restore();
    });
  }
  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    const geometry = this.coordinates(); if (!geometry) return null;
    const left = Math.min(geometry.left, geometry.right) - 5; const right = Math.max(geometry.left, geometry.right) + 5;
    const top = Math.min(geometry.tpY, geometry.slY, geometry.entryY) - 5; const bottom = Math.max(geometry.tpY, geometry.slY, geometry.entryY) + 5;
    return x >= left && x <= right && y >= top && y <= bottom ? { externalId: "saved-position", zOrder: "normal", cursorStyle: "crosshair" } : null;
  }
  describe(id: string | undefined): string { return id === "saved-position" ? describeChartSavedPosition(this.position) : ""; }
}
