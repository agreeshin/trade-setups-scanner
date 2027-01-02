import { isTrendBlendLambda, type OptimizationAnalytics, type OptimizationSpec, type StudyTrendMode } from "../lib/optimization-api";
import { isContinuousLookbackDays, MAX_CONTINUOUS_THRESHOLDS, type ContinuousConfig, type ContinuousStudySpec } from "../lib/continuous-api";
import type { Algorithm } from "./platform-controls";
import { replayRange } from "./platform-controls";
import type { CatalogInstrument } from "./instrument-picker";
import type { TrendBendDays } from "../lib/analytics-api";
import { buildForecastRecipe, initialForecastRecipeDraft, type ForecastRecipeDraft } from "../lib/forecast-recipe";
import { MAX_TRADE_HORIZON_MINUTES } from "../lib/trade-horizon";
import { getParameter, parameterChoicesText, parameterText, parseParameter, parseParameterChoices, setParameter, type AlgorithmParams, type ParameterField, type ParameterValue } from "../lib/algorithm-parameters";

export type SearchField = ParameterField;
export interface DomainDraft { baseline: string; search: boolean; values: string }
export type DomainDrafts = Record<string, DomainDraft>;
export const ANALYTICS_SEARCH_FIELDS: SearchField[] = [
  { key: "clusterEnabled", label: "Кластеризация", type: "boolean", min: 0, max: 1, unit: "", description: "Объединять соседние сигналы одной монеты в группы и брать один сетап из каждой.", optimization: { enabledByDefault: true, values: [false, true] } },
  { key: "clusterGapMinutes", label: "Разрыв кластера, мин", type: "integer", min: 1, max: 10080, unit: "мин", description: "Максимальный разрыв между сигналами, при котором они считаются одной группой.", optimization: { enabledByDefault: true, values: [240, 480] } },
  { key: "timeShiftMinutes", label: "Time-shift, мин", type: "integer", min: 0, max: 43200, unit: "мин", description: "Через сколько минут после сигнала открывать сделку.", optimization: { enabledByDefault: true, values: [0, 5] } },
  { key: "priceChangePct", label: "Гейт цены, %", type: "nullable", min: -100, max: 1000, unit: "%", description: "Требуемое смещение цены при входе. Пустое значение отключает условие.", optimization: { enabledByDefault: true, values: [null, 0, 1] } },
];
export const ANALYTICS_BASELINE: OptimizationAnalytics = { clusterEnabled: true, clusterGapMinutes: 480, timeShiftMinutes: 0, priceChangePct: null };
export const DEFAULT_AXIS = "4, 6, 8, 10, 12, 14, 16, 18, 20";
// Bounds the form's retained text and expanded search domains, not the server's search algorithm.
const MAX_DOMAIN_VALUES = 256;
export function initialDomains(fields: SearchField[], params: AlgorithmParams): DomainDrafts {
  return Object.fromEntries(fields.map((field) => [field.key, {
    baseline: parameterText(getParameter(params, field)), search: field.optimization?.enabledByDefault ?? false,
    values: parameterChoicesText(field, field.optimization?.values ?? [getParameter(params, field) as ParameterValue ?? null]),
  }]));
}
function parseDomains<T extends ParameterValue>(fields: SearchField[], drafts: DomainDrafts, algorithm: boolean, typed: (value: ParameterValue) => T) {
  const baseline: Record<string, T> = {};
  const search: Record<string, T[]> = {};
  for (const field of fields) {
    const draft = drafts[field.key];
    if (!draft) throw new Error(`Не заполнено поле «${field.label}».`);
    baseline[field.key] = typed(parseParameter(field, draft.baseline, algorithm));
    if (!draft.search) continue;
    search[field.key] = parseParameterChoices(field, draft.values, algorithm).map(typed);
  }
  return { baseline, search };
}
function booleanValue(value: ParameterValue | undefined): boolean {
  if (typeof value !== "boolean") throw new Error("Кластеризация: требуется true или false.");
  return value;
}
function numberValue(value: ParameterValue | undefined): number {
  if (typeof value !== "number") throw new Error("Требуется числовое значение аналитики.");
  return value;
}
function nullableValue(value: ParameterValue | undefined): number | null {
  return value === null ? null : numberValue(value);
}
export function parseAxis(raw: string, name: string): number[] {
  const parts = raw.split(",");
  const values = parts.map((part) => part.trim() ? Number(part.trim()) : NaN);
  if (raw.length > 8192 || values.length > 64 || values.some((value) => !Number.isFinite(value) || value <= 0 || value > 100) || new Set(values).size !== values.length) {
    throw new Error(`${name}: укажите от 1 до 64 уникальных конечных уровней больше 0 и не больше 100 через запятую.`);
  }
  return values;
}
export function integerInput(raw: string, name: string, min: number, max = Number.MAX_SAFE_INTEGER): number {
  const value = Number(raw);
  if (!raw.trim() || !Number.isSafeInteger(value) || value < min || value > max) throw new Error(`${name}: требуется целое число от ${min} до ${max}.`);
  return value;
}
function nonnegativeDecimalInput(raw: string, name: string): number {
  const text = raw.trim();
  const value = Number(text);
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(text) || !Number.isFinite(value) || value < 0) {
    throw new Error(`${name}: требуется конечное неотрицательное десятичное число с точкой; 0 отключает частотный гейт.`);
  }
  return value;
}
export interface ScopeDraft {
  from: string; to: string; symbols: string; direction: "short" | "long";
  setupMaturity: string; horizonMinutes: string; tpLevels: string; slLevels: string;
  minClosedPerCell: string; minSetupsPerDay: string; seed: string; maxTrials: string; maxSeconds: string;
  trendMode?: StudyTrendMode; trendBendDays?: TrendBendDays;
  trendBlendLambda?: string; minForecastExpectancy?: string;
  forecast?: ForecastRecipeDraft | undefined;
}
export const initialScope = (): ScopeDraft => ({ from: "", to: "", symbols: "", direction: "short", setupMaturity: "0", horizonMinutes: "10080", tpLevels: DEFAULT_AXIS, slLevels: DEFAULT_AXIS, minClosedPerCell: "1", minSetupsPerDay: "4", seed: "42", maxTrials: "256", maxSeconds: "3600", trendMode: "mean", trendBendDays: "linear", trendBlendLambda: "0.7", minForecastExpectancy: "0", forecast: initialForecastRecipeDraft() });

export function restoreStudyDirection(directions: Algorithm["studyDirections"], direction: ScopeDraft["direction"]): ScopeDraft["direction"] {
  return directions.includes(direction) ? direction : directions[0];
}

export function restoreDomains(fields: SearchField[], baseline: AlgorithmParams, search: Record<string, ParameterValue[]>): DomainDrafts {
  return Object.fromEntries(fields.map((field) => [field.key, {
    baseline: parameterText(getParameter(baseline, field)), search: Object.hasOwn(search, field.key),
    values: parameterChoicesText(field, search[field.key] ?? field.optimization?.values ?? [getParameter(baseline, field) as ParameterValue ?? null]),
  }]));
}

function buildStudyParameters(algorithm: Algorithm, scope: ScopeDraft, catalog: CatalogInstrument[], params: DomainDrafts, analytics: DomainDrafts): ContinuousStudySpec {
  if (!algorithm.studyDirections.includes(scope.direction)) throw new Error(`Допустимые направления: только ${algorithm.studyDirections.join(", ").toUpperCase()}.`);
  if (scope.forecast?.method === "trend_sum_r") throw new Error("Тренд сумм в рисках доступен только для ручной Аналитики и графика Сетапов, не для исследований.");
  const trendMode = scope.trendMode ?? "mean";
  const trendBendDays = scope.forecast?.method === "trend" ? scope.forecast.bendDays : scope.trendBendDays ?? "linear";
  if (!["mean", "forecast", "blend"].includes(trendMode) || !["7", "14", "30", "linear"].includes(trendBendDays)) throw new Error("Проверьте тип матожидания и перегиб тренда.");
  // A new explicit recipe is shared with the saved artifact even in mean mode.
  // It does not activate F scoring; legacy absence must remain absent.
  const forecast = scope.forecast !== undefined ? buildForecastRecipe(scope.forecast) : undefined;
  const trendBlendLambda = Number(scope.trendBlendLambda ?? "0.7");
  if (trendMode === "blend" && !isTrendBlendLambda(trendBlendLambda)) throw new Error("Доля прогноза λ: 0.05–0.95 с шагом 0.01.");
  const minForecastExpectancy = nonnegativeDecimalInput(scope.minForecastExpectancy ?? "0", "Минимальный прогноз матрицы");
  if (minForecastExpectancy > 100) throw new Error("Минимальный прогноз матрицы: от 0 до 100 R.");
  const symbols = [...new Set(scope.symbols.split(/[\s,;]+/).filter(Boolean))];
  if (!symbols.length) throw new Error("Выберите хотя бы один исторический инструмент.");
  const instruments = symbols.map((symbol) => {
    const instrument = catalog.find((item) => item.symbol === symbol);
    if (!instrument) throw new Error(`Инструмент ${symbol} отсутствует в historical-каталоге. Уберите его или обновите каталог.`);
    return { exchange: instrument.exchange, category: instrument.category, symbol: instrument.symbol };
  });
  const algorithmValues = parseDomains(algorithm.fields, params, true, (value) => value);
  const analyticsValues = parseDomains(ANALYTICS_SEARCH_FIELDS, analytics, false, (value) => value);
  const analyticsParams: OptimizationAnalytics = {
    clusterEnabled: booleanValue(analyticsValues.baseline.clusterEnabled),
    clusterGapMinutes: numberValue(analyticsValues.baseline.clusterGapMinutes),
    timeShiftMinutes: numberValue(analyticsValues.baseline.timeShiftMinutes),
    priceChangePct: nullableValue(analyticsValues.baseline.priceChangePct),
  };
  const analyticsSearch: OptimizationSpec["analyticsSearch"] = {};
  if (analyticsValues.search.clusterEnabled) analyticsSearch.clusterEnabled = analyticsValues.search.clusterEnabled.map(booleanValue);
  if (analyticsValues.search.clusterGapMinutes) analyticsSearch.clusterGapMinutes = analyticsValues.search.clusterGapMinutes.map(numberValue);
  if (analyticsValues.search.timeShiftMinutes) analyticsSearch.timeShiftMinutes = analyticsValues.search.timeShiftMinutes.map(numberValue);
  if (analyticsValues.search.priceChangePct) analyticsSearch.priceChangePct = analyticsValues.search.priceChangePct.map(nullableValue);
  return {
    algorithmId: algorithm.id, algorithmVersion: algorithm.version,
    algorithmParams: algorithm.fields.reduce((effective, field) => setParameter(effective, field, algorithmValues.baseline[field.key]!), algorithm.params), algorithmSearch: algorithmValues.search,
    analyticsParams, analyticsSearch,
    instruments, direction: scope.direction,
    trendMode, trendBendDays,
    ...(forecast ? { forecast } : {}),
    ...(trendMode === "blend" ? { trendBlendLambda } : {}), minForecastExpectancy,
    horizonMinutes: integerInput(scope.horizonMinutes, "Горизонт", 1, MAX_TRADE_HORIZON_MINUTES),
    tpLevels: parseAxis(scope.tpLevels, "TP"), slLevels: parseAxis(scope.slLevels, "SL"),
    minClosedPerCell: integerInput(scope.minClosedPerCell, "Минимум закрытых на ячейку", 1),
    seed: integerInput(scope.seed, "Seed", 0),
    maxTrials: integerInput(scope.maxTrials, "Бюджет trials", 1, 4096), maxSeconds: integerInput(scope.maxSeconds, "Бюджет времени", 1, 86400),
  };
}

export function buildOptimizationSpec(algorithm: Algorithm, scope: ScopeDraft, catalog: CatalogInstrument[], params: DomainDrafts, analytics: DomainDrafts): OptimizationSpec {
  const range = replayRange(scope.from, scope.to);
  if (range.fromUnix % 60 !== 0 || range.toUnix % 60 !== 0) throw new Error("Границы периода должны совпадать с минутной сеткой.");
  const maturity = Number(scope.setupMaturity);
  if (!scope.setupMaturity.trim() || !Number.isFinite(maturity) || maturity < 0 || maturity > 1 || Math.abs(maturity * 10 - Math.round(maturity * 10)) > 1e-8) throw new Error("Зрелость: число от 0 до 1 с шагом 0.1, фиксированное для исследования.");
  return { ...buildStudyParameters(algorithm, scope, catalog, params, analytics), ...range, setupMaturity: maturity,
    minSetupsPerDay: nonnegativeDecimalInput(scope.minSetupsPerDay, "Минимум сетапов в день") };
}

export interface ContinuousDraft { lookbackDays: string; minSetupsPerDay: string; minMeanExpectancy: string; adaptiveEnabled: boolean }
export function buildContinuousConfig(algorithm: Algorithm, scope: ScopeDraft, catalog: CatalogInstrument[], params: DomainDrafts, analytics: DomainDrafts, draft: ContinuousDraft): ContinuousConfig {
  const parts = draft.minSetupsPerDay.split(",");
  if (draft.minSetupsPerDay.length > 8192 || parts.length > MAX_DOMAIN_VALUES) throw new Error("Список порогов: не больше 256 значений.");
  const thresholds = [...new Set(parts.map((part) => nonnegativeDecimalInput(part, "Список минимума сетапов в день")))];
  if (thresholds.length > MAX_CONTINUOUS_THRESHOLDS) throw new Error(`Список порогов: не больше ${MAX_CONTINUOUS_THRESHOLDS} уникальных профилей.`);
  const lookbackDays = nonnegativeDecimalInput(draft.lookbackDays, "Последние N дней");
  if (!isContinuousLookbackDays(lookbackDays)) throw new Error("Последние N дней: период от 1 минуты до 3660 суток, длительность в целых секундах. Дробные сутки разрешены.");
  const mean = Number(draft.minMeanExpectancy);
  if (!/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/.test(draft.minMeanExpectancy.trim()) || !Number.isFinite(mean)) throw new Error("Минимальное среднее матожидание: требуется конечное число с десятичной точкой.");
  return { lookbackDays, minSetupsPerDay: thresholds,
    minMeanExpectancy: mean, adaptiveEnabled: draft.adaptiveEnabled, study: buildStudyParameters(algorithm, scope, catalog, params, analytics) };
}
