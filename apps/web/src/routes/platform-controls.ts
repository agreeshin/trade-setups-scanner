import { effectiveTimezone, formatUnix, parseZonedDateTimeInput, zonedDateTimeInput, zonedDayStart } from "../lib/datetime-format";
import { apiFetch } from "../lib/platform-api";
import type { AdaptiveRecommendation } from "../lib/setup-recommendation";
import type { SetupTradeOutcome } from "../lib/setup-outcomes-api";
import type { AlgorithmParams, ParameterField } from "../lib/algorithm-parameters";

export type StudyDirection = "short" | "long";

export interface FixedAnalytics {
  direction: StudyDirection;
  tpPct: number | null;
  slPct: number | null;
  timeShiftMinutes: number;
  priceChangePct: number | null;
}

export function parseFixedAnalytics(draft: {
  direction: StudyDirection; tpPct: string; slPct: string; timeShiftMinutes: string; priceChangePct: string | null;
}): FixedAnalytics {
  const tpPct = draft.tpPct.trim() ? Number(draft.tpPct) : null;
  const slPct = draft.slPct.trim() ? Number(draft.slPct) : null;
  if ((tpPct === null) !== (slPct === null) || [tpPct, slPct].some(v => v !== null && !(v > 0 && v <= 100))) {
    throw new Error("Укажите TP и SL вместе: больше 0 и не более 100%, либо очистите оба поля.");
  }
  const timeShiftMinutes = Number(draft.timeShiftMinutes);
  if (!Number.isInteger(timeShiftMinutes) || timeShiftMinutes < 0 || timeShiftMinutes > 43200) {
    throw new Error("Сдвиг времени должен быть целым числом от 0 до 43 200 минут.");
  }
  const priceChangePct = draft.priceChangePct === null ? null : Number(draft.priceChangePct);
  if (priceChangePct !== null && (!draft.priceChangePct?.trim() || !(priceChangePct >= -100 && priceChangePct <= 1000))) {
    throw new Error("Укажите порог изменения цены от −100 до 1000%.");
  }
  return { direction: draft.direction, tpPct, slPct, timeShiftMinutes, priceChangePct };
}

export interface Algorithm {
  id: string;
  name: string;
  externalName?: string;
  manualOnly?: boolean;
  continuousSupported?: boolean;
  actualRefreshSupported?: boolean;
  liveSupport?: { fixed: boolean; adaptive: boolean };
  manualSupported?: boolean;
  draftSupported?: boolean;
  fixedVersion?: "1" | "2";
  fixedParams?: AlgorithmParams;
  fixedAnalytics?: FixedAnalytics;
  geometryDraft?: { version: "2"; params: AlgorithmParams; fields: ParameterField[] };
  version: string;
  description: string;
  studyDirections: readonly [StudyDirection, ...StudyDirection[]];
  enabled: boolean;
  params: AlgorithmParams;
  fields: ParameterField[];
}

export const algorithmDisplayName = (algorithm: Pick<Algorithm, "name" | "externalName">): string => algorithm.externalName ?? algorithm.name;

export interface SetupRow<Id extends number | string = number> {
  id?: Id;
  exchange: string;
  category?: string;
  symbol: string;
  algorithmId: string;
  externalName?: string | null;
  origin?: string;
  adaptiveSlotId?: number | null;
  adaptiveGenerationId?: number | null;
  recommendation?: AdaptiveRecommendation | null;
  fixedRecommendation?: FixedAnalytics | null;
  tradeOutcome?: SetupTradeOutcome | null;
  algorithmVersion?: string;
  params?: AlgorithmParams;
  direction?: "short";
  score?: number | null;
  details?: {
    growthPct: string | null;
    volumeLongRatio: string | null;
    volumeShortRatio: string | null;
    overLong: boolean;
    overShort: boolean;
    missingMinutes: number;
  } | null;
  openTimeUnix: number;
  closeTimeUnix: number;
  closePrice: string;
}

/** Raw replay identities are opaque strings, not saved setup/chart IDs. */
export type ReplaySetupRow = SetupRow<number | string>;

export const localTimezoneLabel = (): string => effectiveTimezone();
export const localTime = (unix: number): string => formatUnix(unix);

export function localDateInput(unix: number): string {
  return zonedDateTimeInput(unix);
}

/** Legacy export name: a changed date now resets to midnight in the configured timezone. */
export function utcMidnightOnDateChange(previous: string, next: string): string {
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(next) || previous.slice(0, 10) === next.slice(0, 10)) return next;
  const picked = parseZonedDateTimeInput(`${next.slice(0, 10)}T12:00`);
  return Number.isFinite(picked) ? zonedDateTimeInput(zonedDayStart(picked)) : next;
}

/** Optimizer end date: today uses current configured-zone time; other date changes keep their time. */
export function nowOnTodayDateChange(previous: string, next: string): string {
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(next) || previous.slice(0, 10) === next.slice(0, 10)) return next;
  const now = localDateInput(Date.now() / 1000);
  return next.slice(0, 10) === now.slice(0, 10) ? now : next;
}

/** End date change: today uses current configured-zone time; other dates use local midnight. */
export function endOfRangeDateChange(previous: string, next: string): string {
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(next) || previous.slice(0, 10) === next.slice(0, 10)) return next;
  const now = localDateInput(Date.now() / 1000);
  return next.slice(0, 10) === now.slice(0, 10) ? now : utcMidnightOnDateChange(previous, next);
}

export function replayRange(from: string, to: string): { fromUnix: number; toUnix: number } {
  const fromUnix = parseZonedDateTimeInput(from);
  const toUnix = parseZonedDateTimeInput(to);
  if (!Number.isFinite(fromUnix) || !Number.isFinite(toUnix) || toUnix <= fromUnix) {
    throw new Error("Укажите корректные даты: конец диапазона должен быть позже начала.");
  }
  return { fromUnix, toUnix };
}

export async function writePlatform(path: string, body: unknown, method = "PUT"): Promise<void> {
  const response = await apiFetch(path, { method, headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  if (response.ok) return;
  if (response.status === 400 && path.startsWith("/v1/algorithms/")) {
    const detail = await response.json().catch(() => null) as { error?: unknown } | null;
    if (detail?.error === "native_live_unavailable") {
      throw new Error("Для этого алгоритма нельзя включить сканирование с постоянными параметрами.");
    }
  }
  if (response.status === 429) {
    const detail = await response.json().catch(() => null) as {
      resource?: string; requested?: number; limit?: number;
    } | null;
    if (detail?.resource && Number.isFinite(detail.requested) && Number.isFinite(detail.limit)) {
      const labels: Record<string, string> = {
        queue_jobs: "очередь задач",
        work_minutes: "объём обработки",
        database_bytes: "бюджет базы данных",
      };
      throw new Error(`Операция отклонена: ${labels[detail.resource] ?? detail.resource} (${detail.requested} > ${detail.limit}). Уменьшите диапазон или повторите позже.`);
    }
  }
  throw new Error(`Не удалось сохранить: HTTP ${response.status}`);
}

export async function savePreference(key: string, value: unknown): Promise<void> {
  const response = await apiFetch("/v1/settings/ui");
  if (!response.ok) throw new Error(`Настройки интерфейса недоступны: HTTP ${response.status}`);
  const current = await response.json() as { value: Record<string, unknown> };
  await writePlatform("/v1/settings/ui", { value: { ...current.value, [key]: value } });
}

export function errorText(error: unknown): string {
  return error instanceof Error ? error.message : "Ошибка соединения";
}
