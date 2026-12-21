import { CHART_TIMEFRAMES, bucketAt, bucketDistance, shiftBucket, type ChartTimeframe } from "./chart-api";
import { apiFetch, PLATFORM_URL } from "./platform-api";

export const MAX_SETUP_CONTEXT_BYTES = 64 * 1024;
export type SavedJson = null | boolean | number | string | SavedJson[] | { [key: string]: SavedJson };
export type SavedSection = { status: "available"; value: SavedJson } | { status: "unavailable"; reason: string };
export type SetupChartView = { status: "available"; value: { timeframe: ChartTimeframe; from: number; to: number } } | { status: "unavailable"; reason: string };
export interface ChartSetupContext {
  version: 1; setupId: number;
  instrument: { instrumentId: number; exchange: string; category: string; symbol: string };
  signalAt: number;
  algorithm: { id: string; version: string | null; params: Record<string, SavedJson> };
  view: SetupChartView; recommendation: SavedSection; outcome: SavedSection; causes: SavedSection;
}
export interface ChartDirectContext { instrumentId: number; timeframe: ChartTimeframe; from: number; to: number }
export type ChartWorkspaceTargetContext = ChartDirectContext;
export type SetupChartNavigation = { status: "available"; at: number; source: "outcome" | "recommendation" | "signal"; view: { timeframe: ChartTimeframe; from: number; to: number } } | { status: "unavailable"; reason: string };
export type ChartContextQuery = { kind: "workspace" } | { kind: "setup"; setupId: number } | ({ kind: "direct" } & ChartDirectContext) | ({ kind: "workspace-target" } & ChartWorkspaceTargetContext) | { kind: "invalid"; error: string };
const record = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const id = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value > 0 && value <= 2147483647;
const byteLength = (value: string): number => new TextEncoder().encode(value).byteLength;
const cleanText = (value: string, max: number): boolean => byteLength(value) <= max && ![...value].some((char) => { const code = char.codePointAt(0)!; return code < 32 || (code >= 127 && code <= 159); });
const text = (value: unknown, max = 128): value is string => typeof value === "string" && value.length > 0 && cleanText(value, max);
const identity = (value: unknown): value is string => typeof value === "string" && /^[A-Za-z0-9_.-]{1,60}$/.test(value);
const unix = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= 4_102_444_800;
const keys = (value: Record<string, unknown>, expected: readonly string[]) => Object.keys(value).length === expected.length && expected.every((key) => Object.hasOwn(value, key));
const invalid = (detail = "Некорректный сохранённый контекст сетапа."): never => { throw new Error(detail); };

type TargetQuery = { status: "absent" } | { status: "invalid"; error: string } | { status: "ready"; value: ChartDirectContext };
function parseTargetQuery(query: URLSearchParams, label: string): TargetQuery {
  const fields = ["instrumentId", "tf", "from", "to"] as const;
  if (!fields.some((field) => query.has(field))) return { status: "absent" };
  if (fields.some((field) => query.getAll(field).length !== 1)) return { status: "invalid", error: `Некорректная ${label} графика: instrumentId, tf, from и to нужны ровно по одному.` };
  const instrument = query.get("instrumentId")!; const tf = query.get("tf")!;
  const start = query.get("from")!; const end = query.get("to")!;
  const instrumentId = Number(instrument); const from = Number(start); const to = Number(end);
  if (!/^[1-9]\d{0,9}$/.test(instrument) || !id(instrumentId)) return { status: "invalid", error: `Некорректный instrumentId: нужен один ID инструмента от 1 до 2147483647.` };
  if (!CHART_TIMEFRAMES.includes(tf as ChartTimeframe)) return { status: "invalid", error: `Некорректный таймфрейм ${label} графика.` };
  if (!/^(?:0|[1-9]\d{0,9})$/.test(start) || !/^(?:0|[1-9]\d{0,9})$/.test(end) || !unix(from) || !unix(to) || from >= to) return { status: "invalid", error: `Некорректные UTC-границы ${label} графика: нужны целые секунды от 0 до 4102444800 и from < to.` };
  const timeframe = tf as ChartTimeframe;
  if (bucketAt(from, timeframe) !== from || bucketAt(to, timeframe) !== to) return { status: "invalid", error: `Границы ${label} графика не выровнены по таймфрейму.` };
  const count = bucketDistance(from, to, timeframe);
  if (count < 1 || count > 1000 || to - from > 1830 * 86400) return { status: "invalid", error: `Окно ${label} графика превышает лимит: от 1 до 1000 свечей и не более 1830 суток.` };
  return { status: "ready", value: { instrumentId, timeframe, from, to } };
}

/** Local navigation only: no position/causes, price inference, current settings or writes.
 * Retain a saved view's timeframe/offsets, moving its anchor from signal to saved entry. */
export function setupChartNavigation(context: ChartSetupContext): SetupChartNavigation {
  const outcome = context.outcome.status === "available" && record(context.outcome.value) ? context.outcome.value : undefined;
  const recommendation = context.recommendation.status === "available" && record(context.recommendation.value) ? context.recommendation.value : undefined;
  let at = context.signalAt; let source: "outcome" | "recommendation" | "signal" = "signal";
  if (outcome && (outcome.status === "tp" || outcome.status === "sl" || outcome.status === "unclosed") && unix(outcome.entryTimeUnix)) { at = outcome.entryTimeUnix; source = "outcome"; }
  else if (recommendation?.recommendedEntryAt !== undefined) {
    if (!unix(recommendation.recommendedEntryAt)) return { status: "unavailable", reason: "Сохранённое рекомендуемое время входа некорректно." };
    at = recommendation.recommendedEntryAt; source = "recommendation";
  } else if (recommendation?.timeShiftMinutes !== undefined) {
    const shift = recommendation.timeShiftMinutes;
    if (typeof shift !== "number" || !Number.isSafeInteger(shift) || shift < 0 || shift > 43_200 || !unix(context.signalAt + shift * 60)) return { status: "unavailable", reason: "Сохранённый сдвиг времени входа некорректен." };
    at = context.signalAt + shift * 60; source = "recommendation";
  }
  const saved = context.view.status === "available" ? context.view.value : undefined;
  const timeframe = saved?.timeframe ?? "1m";
  const count = saved ? bucketDistance(saved.from, saved.to, timeframe) : 400;
  const before = saved ? bucketDistance(saved.from, bucketAt(context.signalAt, timeframe), timeframe) : 200;
  let from = shiftBucket(bucketAt(at, timeframe), timeframe, -before); let to = shiftBucket(from, timeframe, count);
  const minimum = timeframe === "1w" ? 345_600 : 0;
  if (from < minimum) { from = minimum; to = shiftBucket(from, timeframe, count); }
  if (to > 4_102_444_800) { to = bucketAt(4_102_444_800, timeframe); from = shiftBucket(to, timeframe, -count); }
  if (from < minimum || from > at || at >= to) return { status: "unavailable", reason: "Сохранённый момент находится за доступными границами окна графика." };
  return { status: "available", at, source, view: { timeframe, from, to } };
}

/** setupId presence wins; direct links never normalize or fall back to the workspace. */
export function parseChartContextQuery(search: string): ChartContextQuery {
  const query = new URLSearchParams(search);
  if (query.has("setupId")) {
    const values = query.getAll("setupId"); const value = values[0] ?? "";
    if (values.length !== 1 || !/^[1-9]\d{0,9}$/.test(value) || !id(Number(value))) return { kind: "invalid", error: "Некорректный setupId: нужен один ID сетапа от 1 до 2147483647." };
    return { kind: "setup", setupId: Number(value) };
  }
  const modes = query.getAll("mode");
  if (modes.length > 1 || (modes.length === 1 && modes[0] !== "workspace")) return { kind: "invalid", error: "Некорректный режим ссылки графика: поддерживается только mode=workspace." };
  const target = parseTargetQuery(query, modes.length === 1 ? "ссылку перехода" : "прямую ссылку");
  if (target.status === "invalid") return { kind: "invalid", error: target.error };
  if (target.status === "absent") return { kind: "workspace" };
  if (modes.length === 1) return { kind: "workspace-target", ...target.value };
  return { kind: "direct", ...target.value };
}
function savedJson(value: unknown): asserts value is SavedJson {
  let nodes = 0;
  const visit = (item: unknown, depth: number): void => {
    if (++nodes > 4096 || depth > 8) return invalid("Сохранённые данные сетапа превышают лимит структуры.");
    if (item === null || typeof item === "boolean" || (typeof item === "number" && Number.isFinite(item))) return;
    if (typeof item === "string") { if (!cleanText(item, 4096)) return invalid(); return; }
    if (Array.isArray(item)) { if (item.length > 256) return invalid(); for (const child of item as unknown[]) visit(child, depth + 1); return; }
    if (record(item)) { const entries = Object.entries(item); if (entries.length > 128) return invalid(); for (const [key, child] of entries) { if (!text(key)) return invalid(); visit(child, depth + 1); } return; }
    return invalid();
  };
  visit(value, 0);
}
function section(value: unknown): SavedSection {
  if (!record(value)) return invalid();
  if (value.status === "unavailable" && keys(value, ["status", "reason"]) && text(value.reason, 256)) return { status: "unavailable", reason: value.reason };
  if (value.status !== "available" || !keys(value, ["status", "value"])) return invalid();
  return { status: "available", value: value.value as SavedJson };
}
function causes(value: SavedSection, signalAt: number): void {
  if (value.status === "unavailable") return;
  if (!Array.isArray(value.value) || value.value.length > 64) return invalid();
  const ids = new Set<string>();
  const price = (item: unknown) => typeof item === "string" && byteLength(item) <= 260 && /^\d+(?:\.\d+)?$/.test(item) && /[1-9]/.test(item);
  for (const item of value.value) {
    if (!record(item) || !keys(item, ["id", "label", "anchorAt", "availableAt", "price", "indicator", ...(Object.hasOwn(item, "end") ? ["end"] : [])]) || !text(item.id) || ids.has(item.id)
      || !text(item.label, 256) || !unix(item.anchorAt) || !unix(item.availableAt) || item.anchorAt > item.availableAt || item.availableAt > signalAt || !price(item.price)) return invalid();
    const indicator = item.indicator;
    if (!record(indicator) || !keys(indicator, ["id", "version", "params"]) || !text(indicator.id) || typeof indicator.version !== "number" || !Number.isSafeInteger(indicator.version) || indicator.version <= 0 || !record(indicator.params)) return invalid();
    if (Object.hasOwn(item, "end") && (!record(item.end) || !keys(item.end, ["at", "price"]) || !unix(item.end.at) || item.end.at < item.anchorAt || item.end.at > item.availableAt || !price(item.end.price))) return invalid();
    ids.add(item.id);
  }
}
/** v1 optional saved JSON sections use {status:'available',value}; never normalize their
 * prices, recommendation/outcome fields, algorithm parameters or opaque cause facts. */
export function parseChartSetupContext(raw: unknown, setupId: number): ChartSetupContext {
  savedJson(raw);
  if (!record(raw) || !keys(raw, ["version", "setupId", "instrument", "signalAt", "algorithm", "view", "recommendation", "outcome", "causes"]) || raw.version !== 1 || !id(raw.setupId) || raw.setupId !== setupId || !unix(raw.signalAt)) return invalid();
  const instrument = raw.instrument;
  if (!record(instrument) || !keys(instrument, ["instrumentId", "exchange", "category", "symbol"]) || !id(instrument.instrumentId)
    || !identity(instrument.exchange) || !identity(instrument.category) || !identity(instrument.symbol)) return invalid("У сохранённого сетапа отсутствует проверенная идентичность инструмента.");
  const algorithm = raw.algorithm;
  if (!record(algorithm) || !keys(algorithm, ["id", "version", "params"]) || !text(algorithm.id)
    || !(algorithm.version === null || text(algorithm.version)) || !record(algorithm.params)) return invalid();
  const view = raw.view; let checkedView: SetupChartView;
  if (record(view) && view.status === "unavailable" && keys(view, ["status", "reason"]) && text(view.reason, 256)) checkedView = { status: "unavailable", reason: view.reason };
  else {
    if (!record(view) || !keys(view, ["status", "value"]) || view.status !== "available" || !record(view.value) || !keys(view.value, ["timeframe", "from", "to"])) return invalid("Сохранённый вид графика некорректен или недоступен.");
    const value = view.value;
    if (!CHART_TIMEFRAMES.includes(value.timeframe as ChartTimeframe) || !unix(value.from) || !unix(value.to) || value.from > raw.signalAt || raw.signalAt >= value.to || value.from >= value.to) return invalid("Сохранённый вид не содержит момент сигнала.");
    const timeframe = value.timeframe as ChartTimeframe;
    if (bucketAt(value.from, timeframe) !== value.from || bucketAt(value.to, timeframe) !== value.to || bucketDistance(value.from, value.to, timeframe) > 1000 || value.to - value.from > 1830 * 86400) return invalid("Сохранённый вид не выровнен по таймфрейму или превышает лимит окна.");
    checkedView = { status: "available", value: { timeframe, from: value.from, to: value.to } };
  }
  const result: ChartSetupContext = { version: 1, setupId, instrument: { instrumentId: instrument.instrumentId, exchange: instrument.exchange, category: instrument.category, symbol: instrument.symbol }, signalAt: raw.signalAt,
    algorithm: { id: algorithm.id, version: algorithm.version, params: algorithm.params }, view: checkedView, recommendation: section(raw.recommendation), outcome: section(raw.outcome), causes: section(raw.causes) };
  for (const item of [result.recommendation, result.outcome]) if (item.status === "available" && !record(item.value)) return invalid();
  causes(result.causes, result.signalAt);
  if (new TextEncoder().encode(JSON.stringify(result)).byteLength > MAX_SETUP_CONTEXT_BYTES) return invalid("Сохранённый контекст превышает лимит размера.");
  return result;
}

/** One replaceable, <=64-KiB context per mounted contextual page. No global cache. */
export async function getChartSetupContext(setupId: number, signal: AbortSignal): Promise<ChartSetupContext> {
  if (!id(setupId)) return invalid();
  if (new URL(PLATFORM_URL || location.origin, location.href).origin !== location.origin) return invalid("Контекст сетапа требует API того же origin.");
  const response = await apiFetch(`/v1/chart/setup-context/${setupId}`, { signal, cache: "no-store", redirect: "error" });
  if (!response.ok) { await response.body?.cancel(); return invalid(response.status === 404 ? "Сохранённый контекст сетапа не найден или недоступен пользователю (HTTP 404)." : `Не удалось открыть сохранённый контекст: HTTP ${response.status}.`); }
  const reader = response.body?.getReader(); if (!reader) return invalid();
  const bytes = new Uint8Array(MAX_SETUP_CONTEXT_BYTES); let length = 0;
  const abort = () => { void reader.cancel().catch(() => { /* Fetch may have already aborted this reader. */ }); };
  signal.addEventListener("abort", abort, { once: true });
  try {
    for (;;) {
      signal.throwIfAborted(); const part = await reader.read(); if (part.done) break;
      if (length + part.value.byteLength > bytes.byteLength) { await reader.cancel(); return invalid("Ответ контекста сетапа превышает лимит размера."); }
      bytes.set(part.value, length); length += part.value.byteLength;
    }
    signal.throwIfAborted();
    const source = new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, length));
    for (const token of source.matchAll(/"(?:[^"\\]|\\.)*"|(-?\d[\d.eE+-]*)/g)) if (token[1] && token[1].length > 128) return invalid("Число в контексте превышает лимит записи.");
    const raw: unknown = JSON.parse(source);
    return parseChartSetupContext(raw, setupId);
  } finally { signal.removeEventListener("abort", abort); reader.releaseLock(); }
}
