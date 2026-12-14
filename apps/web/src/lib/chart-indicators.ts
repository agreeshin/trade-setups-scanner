import { CHART_TIMEFRAMES, bucketAt, bucketDistance, shiftBucket, type ChartTimeframe } from "./chart-api";
import { apiFetch } from "./platform-api";

export const MAX_CHART_INDICATORS = 8;
export const MAX_INDICATOR_ITEMS = 32_768;
const MAX_RESPONSE_BYTES = 16 * 1024 * 1024;
export const IMBALANCE_TIMEFRAMES = ["15m", "30m", "1h", "2h", "4h", "1d", "1w"] as const;
export type ImbalanceTimeframe = typeof IMBALANCE_TIMEFRAMES[number];
export const IMBALANCE_STYLE_KEYS = ["bearishOpen", "bullishOpen", "bearishFilled", "bullishFilled"] as const;
export type ImbalanceStyleKey = typeof IMBALANCE_STYLE_KEYS[number];
export interface ImbalanceStyle { visible?: boolean; borderColor: string; fillColor: string; borderOpacity: number; fillOpacity: number; lineStyle: IndicatorLineStyle; widths: Record<ImbalanceTimeframe, number> }
export type ImbalanceStyles = Record<ImbalanceStyleKey, ImbalanceStyle>;
export type IndicatorId = "pivot-high-ray" | "rsi-wilder" | "rsi-divergence" | "imbalance";
export type IndicatorLineStyle = "solid" | "dashed" | "dotted";
export type IndicatorComputation = { instanceId: string; definitionId: "pivot-high-ray"; version: 1 | 2; params: { leftMinutes: number; rightMinutes: number; confirmationMinutes?: number } }
  | { instanceId: string; definitionId: "rsi-wilder"; version: 1; params: { length: number } }
  | { instanceId: string; definitionId: "rsi-divergence"; version: 1 | 2; params: DivergenceParams }
  | { instanceId: string; definitionId: "imbalance"; version: 1; params: { timeframes: ImbalanceTimeframe[]; minWidthPercent: number } };
export type DivergenceParams = Record<"length" | "leftBars" | "rightBars" | "maxLag" | "maxDistance" | "minMultiplicity", number>;
export interface IndicatorPresentation extends Partial<DivergencePresentation> { color: string; width: number; lineStyle: IndicatorLineStyle; overbought: number; oversold: number; imbalanceStyles?: ImbalanceStyles }
export interface DivergencePresentation { bullishColor: string; bearishColor: string; bullishOpacity: number; bearishOpacity: number }
export interface ChartIndicator { computation: IndicatorComputation; visible: boolean; presentation: IndicatorPresentation }
export type IndicatorParameter = { name: string; kind: "integer" | "number"; default: number; minimum: number; maximum: number }
  | { name: "timeframes"; kind: "timeframes"; default: ImbalanceTimeframe[] };
export interface IndicatorDefinition {
  id: IndicatorId; version: 1 | 2; parameters: IndicatorParameter[];
  input: { timeframe: string; chartTimeframes: ChartTimeframe[] };
  outputs: { name: string; availability: "implemented" | "unavailable"; reason: string | null }[];
  presentationDefaults: { color: string; width: number; lineStyle: IndicatorLineStyle; overbought: string | null; oversold: string | null };
}
export interface IndicatorCatalog { schemaVersion: 1; definitions: IndicatorDefinition[]; limits: { maxInstances: number; maxViewportBuckets: number } }
export interface IndicatorScope { instrumentId: number; timeframe: ChartTimeframe; from: number; to: number; asOf: number }
export type IndicatorQuality = { status: "ready" } | { status: "warmup"; observed: number; required: number } | { status: "unavailable"; reason: string };
export interface IndicatorValue { openAt: number; closeAt: number; availableAt: number; value: string | null; quality: IndicatorQuality }
export interface IndicatorRay { id: string; anchorAt: number; availableAt: number; price: string; endedAt: number | null; endAvailableAt: number | null; activeAtFrom: boolean }
export interface IndicatorDivergenceAnchor { priceAt: number; rsiAt: number; price: string; rsi: string }
export interface IndicatorDivergence {
  id: string; direction: "bullish" | "bearish"; startAt: number; endAt: number | null; throughAt: number;
  price: string; rsi: string; multiplicity: number; endReason: "midline" | "broken" | "gap" | null; anchor: IndicatorDivergenceAnchor;
}
export interface IndicatorEvent { kind: "confirmed" | "ended"; objectId: string; anchorAt: number; availableAt: number }
export interface IndicatorImbalanceSegment {
  id: string; timeframe: ImbalanceTimeframe; direction: "bearish" | "bullish";
  lower: string; upper: string; originalLower: string; originalUpper: string; startAt: number; endAt: number | null;
}
export interface IndicatorResult {
  instance: IndicatorComputation; quality: IndicatorQuality; outputs: { name: string; quality: IndicatorQuality }[];
  sourceManifestId?: string | null;
  values: IndicatorValue[]; objects: IndicatorRay[]; events: IndicatorEvent[];
  /** v1 compatibility key: absent for older backend revisions; required for rsi-divergence. */
  zones?: IndicatorDivergence[];
  imbalanceSegments?: IndicatorImbalanceSegment[];
}
export interface IndicatorResponse { scope: IndicatorScope; instances: IndicatorResult[] }
export interface IndicatorStatus { kind: "idle" | "loading" | "ready" | "error"; error?: string; summaries?: string[] }
const record = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const integer = (value: unknown, min: number, max: number): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= min && value <= max;
const stamp = (value: unknown): value is number => integer(value, 0, 4_102_444_800);
const identifier = (value: unknown): value is string => typeof value === "string" && /^[a-zA-Z0-9_.:-]{1,128}$/.test(value);
const decimal = (value: unknown): value is string => typeof value === "string" && value.length <= 64 && /^-?\d+(?:\.\d+)?$/.test(value) && Number.isFinite(Number(value));
export const indicatorColor = (value: string): boolean => /^#(?:[\da-f]{3}|[\da-f]{6})$/i.test(value);
export const indicatorLineDash = ({ width, lineStyle }: Pick<IndicatorPresentation, "width" | "lineStyle">): number[] => lineStyle === "solid" ? [] : lineStyle === "dashed" ? [width * 4, width * 3] : [width, width * 2];
export const indicatorName = (id: IndicatorId): string => id === "pivot-high-ray" ? "Экстремум" : id === "rsi-divergence" ? "RSI-дивергенция" : id === "imbalance" ? "Имбаланс" : "RSI";
export const validImbalanceTimeframes = (value: unknown): value is ImbalanceTimeframe[] => Array.isArray(value) && value.length > 0 && value.length <= IMBALANCE_TIMEFRAMES.length
  && new Set(value).size === value.length && value.every((tf: unknown) => IMBALANCE_TIMEFRAMES.includes(tf as ImbalanceTimeframe));
export function defaultImbalanceStyles(): ImbalanceStyles {
  const style = (color: string, filled: boolean): ImbalanceStyle => ({ visible: true, borderColor: color, fillColor: color, borderOpacity: filled ? 50 : 60, fillOpacity: filled ? 10 : 15,
    lineStyle: filled ? "dotted" : "dashed", widths: { "15m": 1, "30m": 1, "1h": 2, "2h": 2, "4h": 3, "1d": 3, "1w": 4 } });
  return { bearishOpen: style("#ef4444", false), bullishOpen: style("#22c55e", false), bearishFilled: style("#eab308", true), bullishFilled: style("#38bdf8", true) };
}
export function validImbalanceStyles(value: unknown): value is ImbalanceStyles {
  return record(value) && Object.keys(value).length === 4 && IMBALANCE_STYLE_KEYS.every((key) => {
    const style = value[key];
    return record(style) && Object.keys(style).length === ("visible" in style ? 7 : 6)
      && (!("visible" in style) || typeof style.visible === "boolean") && typeof style.borderColor === "string" && indicatorColor(style.borderColor)
      && typeof style.fillColor === "string" && indicatorColor(style.fillColor) && integer(style.borderOpacity, 0, 100) && integer(style.fillOpacity, 0, 100)
      && ["solid", "dashed", "dotted"].includes(String(style.lineStyle)) && record(style.widths) && Object.keys(style.widths).length === IMBALANCE_TIMEFRAMES.length
      && IMBALANCE_TIMEFRAMES.every((tf) => record(style.widths) && integer(style.widths[tf], 1, 5));
  });
}
// One zone may be split into several closed/open rectangles with the same stable source ID.
export const imbalanceSegmentKey = (segment: IndicatorImbalanceSegment): string => JSON.stringify([segment.id, segment.timeframe, segment.direction, segment.lower, segment.upper, segment.startAt, segment.endAt]);
export function computationKey(instance: IndicatorComputation): string {
  return JSON.stringify(instance.definitionId === "pivot-high-ray" ? [instance.instanceId, instance.definitionId, instance.version, instance.params.leftMinutes, instance.params.rightMinutes, instance.params.confirmationMinutes]
    : instance.definitionId === "rsi-wilder" ? [instance.instanceId, instance.definitionId, instance.version, instance.params.length]
    : instance.definitionId === "imbalance" ? [instance.instanceId, instance.definitionId, instance.version, [...instance.params.timeframes].sort(), instance.params.minWidthPercent]
    : [instance.instanceId, instance.definitionId, instance.version, instance.params.length, instance.params.leftBars, instance.params.rightBars, instance.params.maxLag, instance.params.maxDistance, instance.params.minMultiplicity]);
}
export function scopeKey(scope: IndicatorScope): string { return JSON.stringify([scope.instrumentId, scope.timeframe, scope.from, scope.to, scope.asOf]); }
export function qualityLabel(quality: IndicatorQuality): string {
  if (quality.status === "ready") return "готов";
  if (quality.status === "warmup") return `прогрев ${quality.observed}/${quality.required}`;
  const reasons: Record<string, string> = { missing_bucket: "пропуск свечи", incomplete_bucket: "неполная свеча", source_unavailable: "источник недоступен", not_implemented: "выход ещё не реализован" };
  return `недоступен: ${reasons[quality.reason] ?? quality.reason}`;
}
function quality(value: unknown): value is IndicatorQuality {
  return record(value) && (value.status === "ready" || (value.status === "warmup" && integer(value.observed, 0, 20_161) && integer(value.required, 1, 20_161))
    || (value.status === "unavailable" && typeof value.reason === "string" && /^[a-z_]{1,80}$/.test(value.reason)));
}
async function boundedJson(response: Response, maxBytes: number): Promise<unknown> {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("Пустой ответ сервера индикаторов.");
  // Fixed byte buffer also bounds stream-chunk metadata (including hostile tiny chunks).
  const buffer = new Uint8Array(maxBytes); let bytes = 0;
  try {
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      if (bytes + part.value.byteLength > maxBytes) { await reader.cancel(); throw new Error("Ответ индикаторов превышает лимит размера."); }
      buffer.set(part.value, bytes); bytes += part.value.byteLength;
    }
    return JSON.parse(new TextDecoder().decode(buffer.subarray(0, bytes))) as unknown;
  } finally { reader.releaseLock(); }
}
async function httpError(response: Response): Promise<never> {
  let code = "";
  try {
    const body = await boundedJson(response, 4096);
    if (record(body) && typeof body.error === "string" && /^[a-z0-9_]{1,80}$/.test(body.error)) code = ` · ${body.error}`;
  } catch { /* Keep HTTP status for a non-JSON or oversized gateway error. */ }
  throw new Error(`Индикаторы недоступны: HTTP ${response.status}${code}.`);
}
export function parseIndicatorCatalog(raw: unknown): IndicatorCatalog {
  if (!record(raw) || raw.schemaVersion !== 1 || !Array.isArray(raw.definitions) || raw.definitions.length > 32 || !record(raw.limits)
    || !integer(raw.limits.maxInstances, 1, MAX_CHART_INDICATORS) || !integer(raw.limits.maxViewportBuckets, 1, 1000)) throw new Error("Неподдерживаемый каталог индикаторов.");
  const definitions: IndicatorDefinition[] = [];
  for (const value of raw.definitions) {
    if (!record(value) || !["pivot-high-ray", "rsi-wilder", "rsi-divergence", "imbalance"].includes(String(value.id)) || (value.version !== 1 && !(["pivot-high-ray", "rsi-divergence"].includes(String(value.id)) && value.version === 2))) continue;
    if (definitions.some((item) => item.id === value.id)) throw new Error("Повтор определения в каталоге индикаторов.");
    const expected = value.id === "imbalance" ? ["timeframes", "minWidthPercent"] : value.id === "pivot-high-ray" ? ["leftMinutes", "rightMinutes", ...(value.version === 2 ? ["confirmationMinutes"] : [])] : value.id === "rsi-wilder" ? ["length"] : ["length", "leftBars", "rightBars", "maxLag", "maxDistance", "minMultiplicity"];
    if (!Array.isArray(value.parameters) || value.parameters.length !== expected.length || !expected.every((name) => Array.isArray(value.parameters) && value.parameters.some((p: unknown) => record(p) && p.name === name))
      || !value.parameters.every((p: unknown) => record(p) && (value.id === "imbalance"
        ? p.name === "timeframes" ? p.kind === "timeframes" && validImbalanceTimeframes(p.default)
          : p.kind === "number" && typeof p.minimum === "number" && p.minimum >= 0 && typeof p.maximum === "number" && Number.isFinite(p.maximum) && p.maximum >= p.minimum && typeof p.default === "number" && Number.isFinite(p.default) && p.default >= p.minimum && p.default <= p.maximum
        : p.kind === "integer" && integer(p.minimum, p.name === "maxLag" ? 0 : 1, 10_080) && integer(p.maximum, p.minimum, 10_080) && integer(p.default, p.minimum, p.maximum)))
      || !record(value.input) || !Array.isArray(value.input.chartTimeframes) || value.input.chartTimeframes.length > CHART_TIMEFRAMES.length
      || !value.input.chartTimeframes.every((tf: unknown) => CHART_TIMEFRAMES.includes(tf as ChartTimeframe))
      || value.input.timeframe !== (value.id === "pivot-high-ray" || value.id === "imbalance" ? "1m" : "chart_timeframe") || !Array.isArray(value.outputs) || value.outputs.length > 8
      || !value.outputs.every((output: unknown) => record(output) && identifier(output.name) && ["implemented", "unavailable"].includes(String(output.availability)) && (output.reason === null || (typeof output.reason === "string" && output.reason.length <= 80)))
      || !record(value.presentationDefaults)) throw new Error("Некорректное определение индикатора.");
    const style = value.presentationDefaults;
    if (typeof style.color !== "string" || !indicatorColor(style.color) || !integer(style.width, 1, 5) || !["solid", "dashed", "dotted"].includes(String(style.lineStyle))
      || !(style.overbought === null || (decimal(style.overbought) && Number(style.overbought) <= 100 && Number(style.overbought) >= 0))
      || !(style.oversold === null || (decimal(style.oversold) && Number(style.oversold) <= 100 && Number(style.oversold) >= 0))) throw new Error("Некорректный стиль индикатора.");
    definitions.push(value as unknown as IndicatorDefinition);
  }
  return { schemaVersion: 1, definitions, limits: { maxInstances: raw.limits.maxInstances, maxViewportBuckets: raw.limits.maxViewportBuckets } };
}
export async function getIndicatorCatalog(signal: AbortSignal): Promise<IndicatorCatalog> {
  const response = await apiFetch("/v1/chart/indicators", { signal });
  signal.throwIfAborted();
  if (!response.ok) return httpError(response);
  return parseIndicatorCatalog(await boundedJson(response, 128 * 1024));
}
export function createChartIndicator(definition: IndicatorDefinition, instanceId: string): ChartIndicator {
  const parameter = (name: string) => { const p = definition.parameters.find((p) => p.name === name)!; if (p.kind === "timeframes") throw new Error("Ожидался числовой параметр индикатора."); return p.default; };
  const computation: IndicatorComputation = definition.id === "pivot-high-ray"
    ? { instanceId, definitionId: definition.id, version: definition.version, params: { leftMinutes: parameter("leftMinutes"), rightMinutes: parameter("rightMinutes"), ...(definition.version === 2 ? { confirmationMinutes: parameter("confirmationMinutes") } : {}) } }
    : definition.id === "rsi-wilder"
      ? { instanceId, definitionId: definition.id, version: 1, params: { length: parameter("length") } }
      : definition.id === "imbalance" ? { instanceId, definitionId: "imbalance", version: 1, params: { timeframes: [...definition.parameters.find((p) => p.kind === "timeframes")!.default], minWidthPercent: parameter("minWidthPercent") } }
      : { instanceId, definitionId: definition.id, version: definition.version, params: { length: parameter("length"), leftBars: parameter("leftBars"), rightBars: parameter("rightBars"), maxLag: parameter("maxLag"), maxDistance: parameter("maxDistance"), minMultiplicity: parameter("minMultiplicity") } };
  const { color, width, lineStyle, overbought, oversold } = definition.presentationDefaults;
  const presentation = { color, width, lineStyle, overbought: Number(overbought ?? 70), oversold: Number(oversold ?? 30) };
  return { computation, visible: true, presentation: { ...presentation, ...(definition.id === "rsi-divergence" ? { bullishColor: "#22c55e", bearishColor: "#ef4444", bullishOpacity: 16, bearishOpacity: 16 } satisfies DivergencePresentation : {}), ...(definition.id === "imbalance" ? { imbalanceStyles: defaultImbalanceStyles() } : {}) } };
}
export function parseIndicatorResponse(raw: unknown, scope: IndicatorScope, requested: readonly IndicatorComputation[]): IndicatorResponse {
  const invalid = () => new Error("Сервер вернул некорректный или несовместимый результат индикаторов.");
  if (!record(raw) || raw.status !== "complete" || raw.nextCursor !== null || !record(raw.scope) || scopeKey(raw.scope as unknown as IndicatorScope) !== scopeKey(scope)
    || !Array.isArray(raw.instances) || raw.instances.length !== requested.length) throw invalid();
  const seen = new Set<string>(); let items = 0;
  for (const result of raw.instances) {
    if (!record(result) || !record(result.instance) || !identifier(result.instance.instanceId) || seen.has(result.instance.instanceId) || !record(result.instance.params)) throw invalid();
    const instanceId = result.instance.instanceId;
    const instance = requested.find((item) => item.instanceId === instanceId);
    if (!instance || computationKey(result.instance as unknown as IndicatorComputation) !== computationKey(instance) || !quality(result.quality)
      || !Array.isArray(result.outputs) || !Array.isArray(result.values) || !Array.isArray(result.objects) || !Array.isArray(result.events)) throw invalid();
    seen.add(instance.instanceId);
    const outputs = instance.definitionId === "pivot-high-ray" ? ["rays", "ray-events"] : instance.definitionId === "rsi-divergence" ? ["zones"] : instance.definitionId === "imbalance" ? ["imbalance-segments"] : ["rsi", "divergences", "bollinger-bands"];
    if (result.outputs.length !== outputs.length || !outputs.every((name) => Array.isArray(result.outputs) && result.outputs.some((o: unknown) => record(o) && o.name === name && quality(o.quality)))
      || result.outputs.some((o: unknown) => record(o) && ["divergences", "bollinger-bands"].includes(String(o.name)) && (!record(o.quality) || o.quality.status !== "unavailable" || o.quality.reason !== "not_implemented"))) throw invalid();
    const zones = result.zones ?? [];
    const segments = result.imbalanceSegments ?? [];
    if (!Array.isArray(segments) || (instance.definitionId === "imbalance" && !Array.isArray(result.imbalanceSegments))) throw invalid();
    if (!Array.isArray(zones) || (instance.definitionId === "rsi-divergence" && !Array.isArray(result.zones))) throw invalid();
    items += result.values.length + result.objects.length + result.events.length + zones.length + segments.length;
    if (items > MAX_INDICATOR_ITEMS || result.values.length > 1000 || (instance.definitionId === "pivot-high-ray" && result.values.length > 0)
      || (instance.definitionId === "rsi-wilder" && (result.objects.length > 0 || result.events.length > 0))
      || (["rsi-divergence", "imbalance"].includes(instance.definitionId) && (result.values.length > 0 || result.events.length > 0 || result.objects.length > 0))) throw invalid();
    let previous = -1;
    for (const point of result.values) {
      if (!record(point) || !stamp(point.openAt) || !stamp(point.closeAt) || !stamp(point.availableAt) || point.openAt <= previous
        || point.openAt < scope.from || point.openAt >= scope.to || bucketAt(point.openAt, scope.timeframe) !== point.openAt || shiftBucket(point.openAt, scope.timeframe, 1) !== point.closeAt
        || point.availableAt < point.closeAt || point.availableAt > scope.asOf || !quality(point.quality)
        || (point.quality.status === "ready" ? !decimal(point.value) || Number(point.value) < 0 || Number(point.value) > 100 : point.value !== null)) throw invalid();
      previous = point.openAt;
    }
    const rays = new Set<string>();
    for (const ray of result.objects) {
      if (!record(ray) || !identifier(ray.id) || rays.has(ray.id) || !stamp(ray.anchorAt) || !stamp(ray.availableAt) || ray.availableAt <= ray.anchorAt || ray.availableAt > scope.asOf
        || ray.anchorAt >= scope.to || !decimal(ray.price) || typeof ray.activeAtFrom !== "boolean"
        || (ray.endedAt === null ? ray.endAvailableAt !== null : !stamp(ray.endedAt) || !stamp(ray.endAvailableAt) || ray.endedAt < ray.availableAt || ray.endedAt <= scope.from || ray.endAvailableAt < ray.endedAt + 60 || ray.endAvailableAt > scope.asOf)) throw invalid();
      rays.add(ray.id);
    }
    const divergenceIds = new Set<string>();
    if (instance.definitionId === "rsi-divergence") for (const zone of zones) {
      if (record(zone) && zone.id === undefined && (zone.direction === "bullish" || zone.direction === "bearish") && stamp(zone.startAt)) zone.id = `${zone.direction}:${zone.startAt}`;
      if (!record(zone) || !identifier(zone.id) || divergenceIds.has(zone.id) || !["bullish", "bearish"].includes(String(zone.direction))
        || !stamp(zone.startAt) || !stamp(zone.throughAt) || zone.throughAt < zone.startAt
        || (zone.endAt === null ? zone.endReason !== null : !stamp(zone.endAt) || zone.endAt < zone.startAt || zone.endReason === null
          || typeof zone.endReason !== "string" || !["midline", "broken", "gap"].includes(zone.endReason))
        || zone.startAt >= scope.to || zone.throughAt > scope.asOf
        || !decimal(zone.price) || !decimal(zone.rsi) || !integer(zone.multiplicity, 1, 0xffffffff)
        || !record(zone.anchor) || !stamp(zone.anchor.priceAt) || !stamp(zone.anchor.rsiAt) || !decimal(zone.anchor.price) || !decimal(zone.anchor.rsi)) throw invalid();
      divergenceIds.add(zone.id);
    } else if (zones.length > 0) throw invalid();
    const segmentIds = new Set<string>();
    if (instance.definitionId === "imbalance") for (const segment of segments) {
      const positive = (value: unknown): value is string => decimal(value) && /^\d+(?:\.\d+)?$/.test(value) && /[1-9]/.test(value);
      if (!record(segment) || !identifier(segment.id) || !instance.params.timeframes.includes(segment.timeframe as ImbalanceTimeframe) || !["bullish", "bearish"].includes(String(segment.direction))
        || !positive(segment.lower) || !positive(segment.upper) || !positive(segment.originalLower) || !positive(segment.originalUpper)
        || compareDecimal(segment.lower, segment.upper) >= 0 || compareDecimal(segment.originalLower, segment.lower) > 0 || compareDecimal(segment.upper, segment.originalUpper) > 0
        || !stamp(segment.startAt) || segment.startAt >= scope.to || segment.startAt > scope.asOf
        || (segment.endAt !== null && (!stamp(segment.endAt) || segment.endAt <= segment.startAt || segment.endAt <= scope.from || segment.endAt > scope.asOf))) throw invalid();
      const key = imbalanceSegmentKey(segment as unknown as IndicatorImbalanceSegment);
      if (segmentIds.has(key)) throw invalid(); segmentIds.add(key);
    } else if (segments.length > 0) throw invalid();
    for (const event of result.events) {
      if (!record(event) || !["confirmed", "ended"].includes(String(event.kind)) || !identifier(event.objectId) || !stamp(event.anchorAt) || !stamp(event.availableAt)
        || event.availableAt <= event.anchorAt || event.availableAt < scope.from || event.availableAt >= scope.to || event.availableAt > scope.asOf) throw invalid();
    }
  }
  // Retain only display data: manifests/raw tokens never become a second browser computation state.
  return { scope, instances: raw.instances as IndicatorResult[] };
}
function compareDecimal(a: string, b: string): number {
  const [wholeA = "", fractionA = ""] = a.split("."); const [wholeB = "", fractionB = ""] = b.split(".");
  const left = wholeA.replace(/^0+/, "") || "0"; const right = wholeB.replace(/^0+/, "") || "0";
  if (left.length !== right.length) return left.length - right.length;
  if (left !== right) return left < right ? -1 : 1;
  const width = Math.max(fractionA.length, fractionB.length); const x = fractionA.padEnd(width, "0"); const y = fractionB.padEnd(width, "0");
  return x === y ? 0 : x < y ? -1 : 1;
}
export async function requestChartIndicators(scope: IndicatorScope, instances: readonly IndicatorComputation[], signal: AbortSignal): Promise<IndicatorResponse> {
  if (instances.length < 1 || instances.length > MAX_CHART_INDICATORS || bucketDistance(scope.from, scope.to, scope.timeframe) > 1000 || scope.to - scope.from > 1830 * 86400) throw new Error("Окно индикаторов превышает лимит: приблизьте график или выберите старший таймфрейм.");
  const response = await apiFetch("/v1/chart/indicator-requests", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ scope, instances }), signal });
  signal.throwIfAborted();
  if (!response.ok) return httpError(response);
  return parseIndicatorResponse(await boundedJson(response, MAX_RESPONSE_BYTES), scope, instances);
}
