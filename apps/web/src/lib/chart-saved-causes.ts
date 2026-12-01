import type { IChartApi, IPrimitivePaneRenderer, ISeriesApi, ISeriesPrimitive, Logical, PrimitiveHoveredItem, SeriesAttachedParameter } from "lightweight-charts";
import type { ChartRange, ChartTimeframe } from "./chart-api";
import type { SavedSection } from "./chart-setup-context";
import { logicalAtTime } from "./chart-navigation";
import { formatUnix } from "./datetime-format";

const MAX_UNIX = 4_102_444_800;
const record = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const unix = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= MAX_UNIX;
const text = (value: unknown): value is string => typeof value === "string" && value.length > 0;
function renderPrice(value: unknown): value is string {
  if (typeof value !== "string" || !/^\d+(?:\.\d+)?$/.test(value) || !/[1-9]/.test(value)) return false;
  const parsed = Number(value); return Number.isFinite(parsed) && parsed > 0;
}

export interface ChartSavedCause {
  id: string;
  label: string;
  anchorAt: number;
  availableAt: number;
  price: string;
  indicatorId: string;
  indicatorVersion: number;
  end: { at: number; price: string } | null;
}
export type SavedCausesResult = { status: "available"; value: readonly ChartSavedCause[] } | { status: "unavailable"; reason: string };
const invalid = (): never => { throw new Error("Сохранённые причины нарушают проверенный контракт контекста"); };

/** Normalize only already-saved facts for pixels; never request or recalculate an indicator. */
export function parseChartSavedCauses(section: SavedSection): SavedCausesResult {
  if (section.status === "unavailable") return { status: "unavailable", reason: section.reason };
  if (!Array.isArray(section.value) || section.value.length > 64) return invalid();
  const result: ChartSavedCause[] = []; const ids = new Set<string>();
  for (const raw of section.value) {
    if (!record(raw) || !text(raw.id) || ids.has(raw.id) || !text(raw.label) || !unix(raw.anchorAt) || !unix(raw.availableAt)
      || raw.anchorAt > raw.availableAt || !renderPrice(raw.price) || !record(raw.indicator) || !text(raw.indicator.id)
      || typeof raw.indicator.version !== "number" || !Number.isSafeInteger(raw.indicator.version) || raw.indicator.version <= 0) return invalid();
    let end: ChartSavedCause["end"] = null;
    if (Object.hasOwn(raw, "end")) {
      if (!record(raw.end) || !unix(raw.end.at) || raw.end.at < raw.anchorAt || raw.end.at > raw.availableAt || !renderPrice(raw.end.price)) return invalid();
      end = { at: raw.end.at, price: raw.end.price };
    }
    ids.add(raw.id); result.push({ id: raw.id, label: raw.label, anchorAt: raw.anchorAt, availableAt: raw.availableAt, price: raw.price, indicatorId: raw.indicator.id, indicatorVersion: raw.indicator.version, end });
  }
  return { status: "available", value: result };
}

export function describeChartSavedCause(cause: ChartSavedCause): string {
  const geometry = cause.end === null ? `метка ${cause.price}` : `отрезок ${cause.price} → ${cause.end.price}, конец ${formatUnix(cause.end.at)}`;
  return `${cause.label} · ${cause.indicatorId} v${cause.indicatorVersion} · ${geometry} · якорь ${formatUnix(cause.anchorAt)} · доступна ${formatUnix(cause.availableAt)}`;
}

export interface SavedCauseColors { line: string }
interface CauseGeometry { cause: ChartSavedCause; anchorX: number; anchorY: number; endX: number; endY: number }
const distance = (x: number, y: number, x1: number, y1: number, x2: number, y2: number): number => {
  const dx = x2 - x1; const dy = y2 - y1; const length = dx * dx + dy * dy;
  if (length === 0) return Math.hypot(x - x1, y - y1);
  const t = Math.max(0, Math.min(1, ((x - x1) * dx + (y - y1) * dy) / length));
  return Math.hypot(x - (x1 + t * dx), y - (y1 + t * dy));
};

/** One bounded batch for at most 64 immutable facts and one replaceable pixel snapshot. */
export class ChartSavedCausesPrimitive implements ISeriesPrimitive, IPrimitivePaneRenderer {
  private requestUpdate: (() => void) | undefined;
  private geometry: CauseGeometry[] | undefined;
  private active = true;
  private readonly views = [{ renderer: () => this, zOrder: () => "top" as const }];
  constructor(private readonly chart: IChartApi, private readonly candles: ISeriesApi<"Candlestick">, private readonly timeframe: ChartTimeframe,
    private readonly domain: () => ChartRange | undefined, private causes: readonly ChartSavedCause[], private colors: SavedCauseColors) {}
  attached({ requestUpdate }: SeriesAttachedParameter): void { this.active = true; this.requestUpdate = requestUpdate; }
  detached(): void { this.active = false; this.requestUpdate = undefined; this.geometry = undefined; this.causes = []; }
  paneViews() { return this.views; }
  updateAllViews(): void { this.geometry = undefined; }
  setColors(colors: SavedCauseColors): void { this.colors = colors; this.geometry = undefined; this.requestUpdate?.(); }
  private coordinates(): CauseGeometry[] {
    if (!this.active) return [];
    if (this.geometry) return this.geometry;
    const domain = this.domain(); this.geometry = []; if (!domain) return this.geometry;
    const scale = this.chart.timeScale(); const x0 = scale.logicalToCoordinate(0 as Logical); const x1 = scale.logicalToCoordinate(1 as Logical);
    if (x0 === null || x1 === null) return this.geometry;
    const at = (time: number) => x0 + (x1 - x0) * logicalAtTime(time, domain.from, this.timeframe);
    for (const cause of this.causes) {
      const anchorY = this.candles.priceToCoordinate(Number(cause.price)); const endY = this.candles.priceToCoordinate(Number(cause.end?.price ?? cause.price));
      if (anchorY === null || endY === null) continue;
      this.geometry.push({ cause, anchorX: at(cause.anchorAt), anchorY, endX: at(cause.end?.at ?? cause.anchorAt), endY });
    }
    return this.geometry;
  }
  draw(target: Parameters<IPrimitivePaneRenderer["draw"]>[0]): void {
    const geometry = this.coordinates(); if (!geometry.length) return;
    target.useMediaCoordinateSpace(({ context, mediaSize }) => {
      context.save(); context.beginPath(); context.rect(0, 0, mediaSize.width, mediaSize.height); context.clip();
      for (const item of geometry) {
        context.strokeStyle = this.colors.line; context.fillStyle = this.colors.line; context.lineWidth = 2; context.setLineDash([]);
        if (item.cause.end !== null) { context.beginPath(); context.moveTo(item.anchorX, item.anchorY); context.lineTo(item.endX, item.endY); context.stroke(); }
        context.beginPath(); context.arc(item.anchorX, item.anchorY, 3, 0, Math.PI * 2); context.fill();
        if (item.cause.end !== null) context.fillRect(item.endX - 2.5, item.endY - 2.5, 5, 5);
      }
      context.restore();
    });
  }
  hitTest(x: number, y: number): PrimitiveHoveredItem | null {
    let nearest: CauseGeometry | undefined; let nearestDistance = 6;
    for (const item of this.coordinates()) {
      const geometryDistance = item.cause.end === null ? Math.hypot(x - item.anchorX, y - item.anchorY) : distance(x, y, item.anchorX, item.anchorY, item.endX, item.endY);
      const candidate = Math.min(geometryDistance, Math.hypot(x - item.endX, y - item.endY));
      if (candidate < nearestDistance) { nearest = item; nearestDistance = candidate; }
    }
    return nearest ? { externalId: `saved-cause:${nearest.cause.id}`, zOrder: "top", distance: nearestDistance, cursorStyle: "crosshair" } : null;
  }
  describe(id: string | undefined): string {
    if (!id?.startsWith("saved-cause:")) return "";
    const cause = this.causes.find((item) => item.id === id.slice("saved-cause:".length)); return cause ? describeChartSavedCause(cause) : "";
  }
}
