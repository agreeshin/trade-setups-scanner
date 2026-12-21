import { CHART_TIMEFRAMES, bucketAt, bucketDistance, shiftBucket, type ChartRange, type ChartTimeframe } from "./chart-api";
import { fetchPlatform } from "./platform-api";

export interface SetupChartNavigationTarget {
  exchange: string;
  category?: string;
  symbol: string;
  atUnix: number;
}

export interface SetupChartCatalogInstrument {
  id: number;
  exchange: string;
  category: string;
  symbol: string;
  status: string;
}

const TIMEFRAME_STORAGE_KEY = "trade-setups-setup-chart-timeframe";
const MAX_CHART_UNIX = 4_102_444_800;

export function readStoredSetupChartTimeframe(): ChartTimeframe {
  try {
    const value = window.localStorage.getItem(TIMEFRAME_STORAGE_KEY);
    return CHART_TIMEFRAMES.includes(value as ChartTimeframe) ? value as ChartTimeframe : "1m";
  } catch {
    return "1m";
  }
}

export function storeSetupChartTimeframe(timeframe: ChartTimeframe): void {
  try {
    window.localStorage.setItem(TIMEFRAME_STORAGE_KEY, timeframe);
  } catch {
    // Navigation must remain usable when browser storage is unavailable.
  }
}

/** Center the setup bucket in a bounded window that is valid for every supported timeframe. */
export function setupChartWindow(atUnix: number, timeframe: ChartTimeframe): ChartRange {
  const count = timeframe === "1w" ? 260 : timeframe === "1M" ? 60 : 400;
  const before = Math.floor(count / 2);
  const center = bucketAt(atUnix, timeframe);
  let from = shiftBucket(center, timeframe, -before);
  let to = shiftBucket(from, timeframe, count);
  const minimum = timeframe === "1w" ? 345_600 : 0;
  if (from < minimum) {
    from = minimum;
    to = shiftBucket(from, timeframe, count);
  }
  if (to > MAX_CHART_UNIX) {
    to = bucketAt(MAX_CHART_UNIX, timeframe);
    from = shiftBucket(to, timeframe, -count);
  }
  if (from < minimum || bucketAt(from, timeframe) !== from || bucketAt(to, timeframe) !== to
    || bucketDistance(from, to, timeframe) !== count || atUnix < from || atUnix >= to) {
    // Keep a deterministic valid range if a setup is at the supported boundary.
    from = minimum;
    to = shiftBucket(minimum, timeframe, count);
  }
  return { from, to };
}

export function setupChartPath(instrumentId: number, timeframe: ChartTimeframe, range: ChartRange): string {
  const query = new URLSearchParams({
    mode: "workspace",
    instrumentId: String(instrumentId),
    tf: timeframe,
    from: String(range.from),
    to: String(range.to),
  });
  return `/chart?${query.toString()}`;
}

const isInstrument = (value: unknown): value is SetupChartCatalogInstrument => {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const instrument = value as Record<string, unknown>;
  return typeof instrument.id === "number" && Number.isSafeInteger(instrument.id) && instrument.id > 0
    && typeof instrument.exchange === "string" && typeof instrument.category === "string"
    && typeof instrument.symbol === "string" && typeof instrument.status === "string";
};

export async function resolveSetupChartInstrument(target: SetupChartNavigationTarget, signal: AbortSignal): Promise<SetupChartCatalogInstrument> {
  const result = await fetchPlatform<{ instruments: unknown[] }>("/v1/instruments", signal);
  if (result.kind !== "ready") throw new Error(`Каталог инструментов недоступен: ${result.kind === "unreachable" ? result.detail : "нет ответа"}.`);
  if (!result.data || !Array.isArray(result.data.instruments) || !result.data.instruments.every(isInstrument)) {
    throw new Error("Некорректный каталог инструментов.");
  }
  const matches = result.data.instruments.filter((instrument) => instrument.exchange === target.exchange
    && instrument.symbol === target.symbol && (target.category === undefined || instrument.category === target.category));
  const unique = new Set(matches.map((instrument) => instrument.id));
  if (unique.size !== 1) {
    throw new Error(matches.length === 0
      ? `Инструмент ${target.symbol} (${target.exchange}${target.category === undefined ? "" : `, ${target.category}`}) не найден в каталоге.`
      : `Инструмент ${target.symbol} найден в каталоге неоднозначно; уточните категорию.`);
  }
  return matches[0]!;
}
