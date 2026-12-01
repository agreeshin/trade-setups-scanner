import { apiFetch } from "./platform-api";

export const CHART_TIMEFRAMES = ["1m", "2m", "5m", "10m", "15m", "30m", "1h", "2h", "4h", "1d", "1w", "1M"] as const;
export type ChartTimeframe = typeof CHART_TIMEFRAMES[number];
export interface ChartBarQuality {
  status?: "saved";
  missingMinutes?: number;
  noTradeMinutes?: number;
}
export interface ChartBar {
  openAt: number; closeAt: number;
  open: string; high: string; low: string; close: string; volume: string; turnover: string;
  complete?: boolean;
  quality?: ChartBarQuality;
}
export interface ChartRange { from: number; to: number }
export interface ChartCoverage {
  status: string;
  missingMinutes: number;
  noTradeMinutes: number;
  incompleteBars: number;
  unknownRanges: ChartRange[];
}
export interface ChartBarsPage { bars: ChartBar[]; range: ChartRange | undefined; coverage: ChartCoverage; latestCloseAt?: number }
export const MAX_VISIBLE_BUCKETS = 2_000;
export const MAX_CACHED_BUCKETS = 10_000;
export const MAX_CHART_RESPONSE_BUCKETS = 1_000;
export const CHART_PAGE_BUCKETS = 200;
const SECONDS: Record<Exclude<ChartTimeframe, "1M">, number> = {
  "1m": 60, "2m": 120, "5m": 300, "10m": 600, "15m": 900, "30m": 1800,
  "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400, "1w": 604800,
};

/** UTC buckets stay immutable; only the chart's labels use the interface timezone. */
export function bucketAt(unix: number, timeframe: ChartTimeframe): number {
  if (timeframe === "1M") {
    const date = new Date(unix * 1000);
    return Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), 1) / 1000;
  }
  const seconds = SECONDS[timeframe];
  const origin = timeframe === "1w" ? 345600 : 0; // Monday, 1970-01-05.
  return Math.floor((unix - origin) / seconds) * seconds + origin;
}
export function shiftBucket(unix: number, timeframe: ChartTimeframe, count: number): number {
  if (timeframe !== "1M") return unix + SECONDS[timeframe] * count;
  const date = new Date(unix * 1000);
  return Date.UTC(date.getUTCFullYear(), date.getUTCMonth() + count, 1) / 1000;
}
export function bucketDistance(from: number, to: number, timeframe: ChartTimeframe): number {
  if (timeframe !== "1M") return (to - from) / SECONDS[timeframe];
  const a = new Date(from * 1000); const b = new Date(to * 1000);
  return (b.getUTCFullYear() - a.getUTCFullYear()) * 12 + b.getUTCMonth() - a.getUTCMonth();
}

export function missingChartRanges(target: ChartRange, covered: readonly ChartRange[]): ChartRange[] {
  let remaining = [target];
  for (const interval of covered) remaining = remaining.flatMap((part) => {
    if (interval.to <= part.from || interval.from >= part.to) return [part];
    const pieces: ChartRange[] = [];
    if (part.from < interval.from) pieces.push({ from: part.from, to: interval.from });
    if (interval.to < part.to) pieces.push({ from: interval.to, to: part.to });
    return pieces;
  });
  return remaining;
}
export function mergeChartRanges(ranges: readonly ChartRange[]): ChartRange[] {
  const merged: ChartRange[] = [];
  for (const interval of [...ranges].sort((a, b) => a.from - b.from)) {
    const last = merged.at(-1);
    if (last && interval.from <= last.to) last.to = Math.max(last.to, interval.to);
    else merged.push({ ...interval });
  }
  return merged;
}

export function isChartBar(raw: unknown): raw is ChartBar {
  if (raw === null || typeof raw !== "object") return false;
  const bar = raw as Record<string, unknown>;
  if (!Number.isSafeInteger(bar.openAt) || !Number.isSafeInteger(bar.closeAt) || Number(bar.closeAt) <= Number(bar.openAt)) return false;
  if (bar.complete !== undefined && typeof bar.complete !== "boolean") return false;
  if (bar.quality === null || (bar.quality !== undefined && (typeof bar.quality !== "object" || Array.isArray(bar.quality)))) return false;
  const quality = (bar.quality ?? {}) as Record<string, unknown>;
  if (quality.status !== undefined && quality.status !== "saved") return false;
  for (const field of ["missingMinutes", "noTradeMinutes"]) {
    const value = quality[field];
    if (value !== undefined && (!Number.isSafeInteger(value) || Number(value) < 0)) return false;
  }
  for (const field of ["open", "high", "low", "close", "volume", "turnover"]) {
    const value = bar[field];
    if (typeof value !== "string" || value.length > 64 || !/^-?\d+(?:\.\d+)?$/.test(value) || !Number.isFinite(Number(value))) return false;
  }
  return Number(bar.volume) >= 0 && Number(bar.turnover) >= 0
    && Number(bar.low) <= Math.min(Number(bar.open), Number(bar.close))
    && Number(bar.high) >= Math.max(Number(bar.open), Number(bar.close));
}

function parseCoverage(raw: unknown): ChartCoverage {
  const legacy = (status: string): ChartCoverage => ({ status, missingMinutes: 0, noTradeMinutes: 0, incompleteBars: 0, unknownRanges: [] });
  if (raw === undefined) return legacy("observed_only");
  if (raw === null || typeof raw !== "object") throw new Error("Сервер не указал покрытие графика.");
  const value = raw as Record<string, unknown>;
  if (typeof value.status !== "string") throw new Error("Сервер не указал покрытие графика.");
  if (value.missingMinutes === undefined && value.noTradeMinutes === undefined && value.incompleteBars === undefined && value.unknownRanges === undefined) return legacy(value.status);
  for (const field of ["missingMinutes", "noTradeMinutes", "incompleteBars"]) {
    const count = value[field];
    if (!Number.isSafeInteger(count) || Number(count) < 0) throw new Error("Сервер вернул некорректное покрытие графика.");
  }
  if (!Array.isArray(value.unknownRanges) || value.unknownRanges.length > MAX_CHART_RESPONSE_BUCKETS || !value.unknownRanges.every((range: unknown) => {
    if (range === null || typeof range !== "object") return false;
    const item = range as Record<string, unknown>;
    return Number.isSafeInteger(item.from) && Number.isSafeInteger(item.to) && Number(item.from) >= 0 && Number(item.from) < Number(item.to);
  })) throw new Error("Сервер вернул некорректные неизвестные интервалы графика.");
  return { status: value.status, missingMinutes: Number(value.missingMinutes), noTradeMinutes: Number(value.noTradeMinutes), incompleteBars: Number(value.incompleteBars), unknownRanges: (value.unknownRanges as ChartRange[]).map((range) => ({ ...range })) };
}

export function describeChartBarQuality(bar: ChartBar): string {
  if (bar.complete) return "Сохранённая свеча полного покрытия";
  const quality = bar.quality;
  if (quality?.missingMinutes === undefined || quality.noTradeMinutes === undefined) return "Качество сохранённой свечи не сообщено";
  return `Неполная сохранённая свеча: отсутствует минут — ${quality.missingMinutes}; подтверждено отсутствие торговли, минут — ${quality.noTradeMinutes}`;
}

export function describeChartCoverage(coverage: ChartCoverage | undefined): string | undefined {
  if (!coverage || (coverage.status !== "observed_only" && coverage.status !== "complete")) return undefined;
  const parts = [];
  if (coverage.missingMinutes > 0) parts.push(`Отсутствует минут: ${coverage.missingMinutes}`);
  if (coverage.noTradeMinutes > 0) parts.push(`Подтверждённое отсутствие торговли: ${coverage.noTradeMinutes} мин`);
  if (coverage.incompleteBars > 0) parts.push(`Неполных сохранённых свечей: ${coverage.incompleteBars}`);
  if (coverage.unknownRanges.length > 0) parts.push(`Неизвестное покрытие: ${coverage.unknownRanges.length} интервалов`);
  return parts.length ? parts.join(" · ") : undefined;
}

/** Only saved platform data; no browser exchange keys, fallback source, or history mutation. */
export async function getChartBars(instrumentId: number, timeframe: ChartTimeframe, range: ChartRange | undefined, signal: AbortSignal, limit?: number): Promise<ChartBarsPage> {
  const query = new URLSearchParams({ instrumentId: String(instrumentId), timeframe });
  if (limit !== undefined) query.set("limit", String(limit));
  if (range) { query.set("from", String(range.from)); query.set("to", String(range.to)); }
  const response = await apiFetch(`/v1/chart/bars?${query}`, { signal });
  if (!response.ok) {
    let code = "";
    try {
      const body: unknown = await response.json();
      if (body && typeof body === "object" && "error" in body && typeof body.error === "string" && /^[a-z0-9_]{1,80}$/.test(body.error)) code = ` · ${body.error}`;
    } catch { /* HTTP status remains actionable for non-JSON gateway failures. */ }
    throw new Error(`Не удалось получить свечи: HTTP ${response.status}${code}.`);
  }
  const body: unknown = await response.json();
  if (!body || typeof body !== "object" || !("bars" in body) || !Array.isArray(body.bars)
    || body.bars.length > MAX_CHART_RESPONSE_BUCKETS || !body.bars.every(isChartBar)) throw new Error("Сервер вернул некорректные данные графика.");
  const bars: ChartBar[] = body.bars;
  for (let index = 0; index < bars.length; index += 1) {
    const bar = bars[index]!;
    if (bucketAt(bar.openAt, timeframe) !== bar.openAt || (index > 0 && bars[index - 1]!.openAt >= bar.openAt)
      || (range && (bar.openAt >= range.to || bar.closeAt <= range.from))) throw new Error("Нарушен порядок или диапазон свечей графика.");
  }
  const metadata = body as Record<string, unknown>;
  let effectiveRange: ChartRange | undefined;
  if (typeof metadata.from === "number" && typeof metadata.to === "number" && Number.isSafeInteger(metadata.from) && Number.isSafeInteger(metadata.to) && metadata.from < metadata.to) {
    effectiveRange = { from: metadata.from, to: metadata.to };
  } else if (metadata.from !== null || metadata.to !== null || bars.length > 0) throw new Error("Сервер не указал проверенные границы графика.");
  if (metadata.nextCursor !== null && metadata.nextCursor !== undefined) throw new Error("Окно графика возвращено не полностью. Уменьшите масштаб.");
  const anchor = metadata.latestAnchor;
  let latestCloseAt: number | undefined;
  if (anchor !== undefined && anchor !== null) {
    if (typeof anchor !== "object" || !("closeAt" in anchor) || typeof anchor.closeAt !== "number" || !Number.isSafeInteger(anchor.closeAt) || anchor.closeAt < 60 || anchor.closeAt % 60 !== 0 || anchor.closeAt > Date.now() / 1000) throw new Error("Сервер вернул некорректный горизонт сохранённых закрытий.");
    latestCloseAt = anchor.closeAt;
  }
  const coverage = parseCoverage(metadata.coverage);
  return { bars, range: effectiveRange, coverage, ...(latestCloseAt !== undefined ? { latestCloseAt } : {}) };
}
