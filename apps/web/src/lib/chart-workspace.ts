import { useEffect, useState, useSyncExternalStore } from "react";
import { CHART_TIMEFRAMES, bucketAt, bucketDistance, type ChartTimeframe } from "./chart-api";
import { MAX_CHART_INDICATORS, indicatorColor, isTriangleId, validImbalanceStyles, validImbalanceTimeframes, validTriangleParams, validTriangleStyle, type ChartIndicator } from "./chart-indicators";
import { apiFetch } from "./platform-api";

export interface ChartPriceRange { min: number; max: number }
export interface ChartViewport { from: number; to: number; priceRange: ChartPriceRange | null }
export interface ChartWorkspaceView { timeframe: ChartTimeframe; from: number | null; to: number | null; priceRange: ChartPriceRange | null }
export interface ChartAcceptedView { timeframe: ChartTimeframe; from: number; to: number; priceRange: null }
export interface ChartPin { instrumentId: number; color: string | null }
const drawingKinds = ["trend", "horizontal", "horizontalRay", "shortPosition", "longPosition", "priceRange", "dateRange"] as const;
export type ChartDrawingKind = typeof drawingKinds[number];
export interface ChartDrawingStyle { color: string; width: number; lineStyle: "solid" | "dashed" | "dotted"; stopColor: string; targetColor: string }
export type ChartDrawing = ChartDrawingStyle & { id: string; kind: ChartDrawingKind; points: { time: number; price: number }[] };
export type ChartDrawingDefaults = Partial<Record<ChartDrawingKind, ChartDrawingStyle>>;
export function defaultDrawingStyle(kind: ChartDrawingKind): ChartDrawingStyle {
  return { color: "#2962ff", width: kind === "trend" ? 2 : 1, lineStyle: "solid", stopColor: "#ef5350", targetColor: "#26a69a" };
}
export interface ChartWorkspace { revision: number; selectedInstrumentId: number | null; pins: ChartPin[]; views: Record<string, ChartWorkspaceView>; indicators: ChartIndicator[]; rsiPanelRatio: number; zoomTimeframe?: ChartTimeframe; drawingsByInstrument?: Record<string, ChartDrawing[]>; drawingDefaults?: ChartDrawingDefaults }
export type ChartWorkspaceOperation = { kind: "select"; instrumentId: number } | { kind: "view"; instrumentId: number; view: ChartWorkspaceView } | { kind: "pins"; pins: ChartPin[] }
  | { kind: "zoomTimeframe"; zoomTimeframe: ChartTimeframe } | { kind: "drawings"; instrumentId: number; drawings: ChartDrawing[]; defaults?: ChartDrawingDefaults }
  | { kind: "indicators"; indicators: ChartIndicator[] } | { kind: "rsiPanelRatio"; rsiPanelRatio: number } | { kind: "acceptView"; instrumentId: number; view: ChartAcceptedView };
interface WorkspaceState { kind: "loading" | "ready" | "error"; workspace: ChartWorkspace | null; error: string | null; saveError: string | null; notice: string | null; saving: boolean; generation: number }
export const MAX_CHART_PINS = 100;
export const MAX_CHART_VIEWS = 500;
export const MAX_CHART_DRAWINGS = 500;
export const MAX_CHART_DRAWINGS_PER_INSTRUMENT = 100;
/** v1 default: RSI occupies one quarter of the chart, matching the renderer. */
export const DEFAULT_RSI_PANEL_RATIO = 0.25;
export const MIN_RSI_PANEL_RATIO = 0.15;
export const MAX_RSI_PANEL_RATIO = 0.5;
export const MAX_WORKSPACE_INDICATORS_BYTES = 8192;
// Compact wire JSON: <=500 drawings with 3 points and 128-byte IDs; seven styles.
// The compact application/client indicator payload remains limited to 8 KiB.
export const MAX_WORKSPACE_RESPONSE_BYTES = 1024 * 1024;
const identity = (id: unknown): id is number => typeof id === "number" && Number.isSafeInteger(id) && id > 0;
const record = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const integer = (value: unknown, min: number, max: number): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= min && value <= max;
const keys = (value: Record<string, unknown>, expected: readonly string[]) => Object.keys(value).length === expected.length && expected.every((key) => Object.hasOwn(value, key));
const invalidIndicators = () => new Error("Некорректные или неподдерживаемые настройки индикаторов · invalid_chart_workspace_indicators.");
function parseWorkspaceIndicators(value: unknown): ChartIndicator[] {
  if (!Array.isArray(value) || value.length > MAX_CHART_INDICATORS) throw invalidIndicators();
  const ids = new Set<string>();
  for (const indicator of value as unknown[]) {
    if (!record(indicator) || !keys(indicator, ["computation", "visible", "presentation"]) || typeof indicator.visible !== "boolean"
      || !record(indicator.computation) || !keys(indicator.computation, ["instanceId", "definitionId", "version", "params"])
      || !record(indicator.presentation)) throw invalidIndicators();
    const computation = indicator.computation; const style = indicator.presentation;
    if (typeof computation.instanceId !== "string" || !/^[A-Za-z0-9_.:-]{1,128}$/.test(computation.instanceId) || ids.has(computation.instanceId)
      || (computation.version !== 1 && !(["pivot-high-ray", "rsi-divergence", "triangles_bullish", "triangles_bearish"].includes(String(computation.definitionId)) && computation.version === 2)) || !record(computation.params)) throw invalidIndicators();
    const params = computation.params;
    if (computation.definitionId === "pivot-high-ray") {
      if (!keys(params, ["leftMinutes", "rightMinutes", ...(computation.version === 2 ? ["confirmationMinutes"] : [])]) || !integer(params.leftMinutes, 1, 10080) || !integer(params.rightMinutes, 1, 10080) || (computation.version === 2 && !integer(params.confirmationMinutes, 1, 1440))) throw invalidIndicators();
    } else if (computation.definitionId === "rsi-wilder") {
      if (!keys(params, ["length"]) || !integer(params.length, 1, 10080)) throw invalidIndicators();
    } else if (computation.definitionId === "rsi-divergence") {
      if (!keys(params, ["length", "leftBars", "rightBars", "maxLag", "maxDistance", "minMultiplicity"])
        || !integer(params.length, 1, 10080) || !integer(params.leftBars, 1, 256) || !integer(params.rightBars, 1, 256)
        || !integer(params.maxLag, 0, 8) || !integer(params.maxDistance, 1, 10080) || !integer(params.minMultiplicity, 1, 32)) throw invalidIndicators();
    } else if (computation.definitionId === "imbalance") {
      if (!keys(params, ["timeframes", "minWidthPercent"]) || !validImbalanceTimeframes(params.timeframes) || typeof params.minWidthPercent !== "number" || !Number.isFinite(params.minWidthPercent) || params.minWidthPercent < 0) throw invalidIndicators();
    } else if (isTriangleId(computation.definitionId)) {
      const effective = computation.definitionId === "triangles" ? { ...triangleFilterDefaults, ...params } : params;
      if (computation.instanceId.length > 64 || !validTriangleParams(effective, computation.definitionId, computation.version)) throw invalidIndicators();
    } else throw invalidIndicators();
    if (typeof style.color !== "string" || !indicatorColor(style.color) || !integer(style.width, 1, 5) || typeof style.lineStyle !== "string" || !["solid", "dashed", "dotted"].includes(style.lineStyle)
      || typeof style.oversold !== "number" || typeof style.overbought !== "number" || !Number.isFinite(style.oversold) || !Number.isFinite(style.overbought)
      || style.oversold < 0 || style.overbought > 100 || style.oversold >= style.overbought) throw invalidIndicators();
    if (computation.definitionId === "rsi-divergence") {
      if (!keys(style, ["color", "width", "lineStyle", "overbought", "oversold", "bullishColor", "bearishColor", "bullishOpacity", "bearishOpacity"])
        || typeof style.bullishColor !== "string" || typeof style.bearishColor !== "string" || !indicatorColor(style.bullishColor) || !indicatorColor(style.bearishColor) || !integer(style.bullishOpacity, 0, 100) || !integer(style.bearishOpacity, 0, 100)) throw invalidIndicators();
    } else if (computation.definitionId === "imbalance") {
      if (!keys(style, ["color", "width", "lineStyle", "overbought", "oversold", "imbalanceStyles"]) || !validImbalanceStyles(style.imbalanceStyles)) throw invalidIndicators();
    } else if (isTriangleId(computation.definitionId)) {
      if (!keys(style, ["color", "width", "lineStyle", "overbought", "oversold", "triangleStyle"]) || !validTriangleStyle(style.triangleStyle)) throw invalidIndicators();
    } else if (!keys(style, ["color", "width", "lineStyle", "overbought", "oversold"])) throw invalidIndicators();
    ids.add(computation.instanceId);
  }
  if (new TextEncoder().encode(JSON.stringify(value)).byteLength > MAX_WORKSPACE_INDICATORS_BYTES) throw invalidIndicators();
  // Keep the queued/fetched bounded snapshot independent of dialog mutations.
  const snapshot = structuredClone(value) as ChartIndicator[];
  for (const { computation } of snapshot) {
    if (computation.definitionId === "rsi-divergence") computation.version = 2;
    if (computation.definitionId === "triangles") computation.params = { ...triangleFilterDefaults, ...computation.params };
  }
  return snapshot;
}

// Saved triangles v1 may predate either set of optional filters.
const triangleFilterDefaults = {
  requireOscillations: false, minUpperThirdPct: 20, minLowerThirdPct: 20, minTransitions: 3,
  requirePoleCorrection: false, maxPoleCorrectionPct: 50, requireCounterCandle: false, maxCounterCandlePct: 40,
};
function parseRsiPanelRatio(value: unknown): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value < MIN_RSI_PANEL_RATIO || value > MAX_RSI_PANEL_RATIO) throw new Error("Некорректная высота панели RSI · invalid_chart_rsi_panel_ratio.");
  return value;
}
const invalidDrawings = () => new Error("Некорректные рисунки графика · invalid_chart_drawings.");
const styleKeys = ["color", "width", "lineStyle", "stopColor", "targetColor"];
function validStyle(style: Record<string, unknown>): boolean {
  return integer(style.width, 1, 5) && typeof style.lineStyle === "string" && ["solid", "dashed", "dotted"].includes(style.lineStyle)
    && [style.color, style.stopColor, style.targetColor].every(color => typeof color === "string" && /^#[0-9a-f]{6}$/i.test(color));
}
function parseDefaults(value: unknown): ChartDrawingDefaults {
  if (!record(value)) throw invalidDrawings();
  for (const [kind, style] of Object.entries(value)) {
    if (!drawingKinds.includes(kind as ChartDrawingKind) || !record(style) || !keys(style, styleKeys) || !validStyle(style)) throw invalidDrawings();
  }
  return structuredClone(value);
}
function parseDrawings(value: unknown): ChartDrawing[] {
  if (!Array.isArray(value) || value.length > MAX_CHART_DRAWINGS_PER_INSTRUMENT) throw invalidDrawings();
  const ids = new Set<string>();
  for (const item of value as unknown[]) {
    if (!record(item) || !keys(item, ["id", "kind", "points", ...styleKeys]) || !validStyle(item)
      || typeof item.id !== "string" || !/^[A-Za-z0-9_.:-]{1,128}$/.test(item.id) || ids.has(item.id)
      || !drawingKinds.includes(item.kind as ChartDrawingKind) || !Array.isArray(item.points)) throw invalidDrawings();
    const position = item.kind === "longPosition" || item.kind === "shortPosition";
    if (item.points.length !== (position ? 3 : item.kind === "horizontal" || item.kind === "horizontalRay" ? 1 : 2)) throw invalidDrawings();
    for (const point of item.points as unknown[]) {
      if (!record(point) || !keys(point, ["time", "price"]) || !integer(point.time, 0, 4_102_444_800)
        || typeof point.price !== "number" || !Number.isFinite(point.price)) throw invalidDrawings();
    }
    if (position) {
      const points = item.points as ChartDrawing["points"];
      const entry = points[0]!; const target = points[1]!; const stop = points[2]!;
      if (stop.time !== entry.time || target.time <= entry.time || !(item.kind === "longPosition"
        ? stop.price < entry.price && entry.price < target.price : target.price < entry.price && entry.price < stop.price)) throw invalidDrawings();
    }
    ids.add(item.id);
  }
  return structuredClone(value) as ChartDrawing[];
}
function parseZoom(value: unknown): ChartTimeframe {
  if (!CHART_TIMEFRAMES.includes(value as ChartTimeframe)) throw new Error("Некорректный период лупы · unsupported_timeframe.");
  return value as ChartTimeframe;
}
function checkedOperation(operation: ChartWorkspaceOperation): ChartWorkspaceOperation {
  if (operation.kind === "zoomTimeframe") {
    if (!keys(operation, ["kind", "zoomTimeframe"])) throw new Error("Некорректные настройки лупы.");
    return { kind: operation.kind, zoomTimeframe: parseZoom(operation.zoomTimeframe) };
  }
  if (operation.kind === "drawings") {
    const defaults = Object.hasOwn(operation, "defaults") ? { defaults: parseDefaults(operation.defaults) } : {};
    if (!keys(operation, ["kind", "instrumentId", "drawings", ...Object.keys(defaults)]) || !identity(operation.instrumentId)) throw invalidDrawings();
    return { kind: operation.kind, instrumentId: operation.instrumentId, drawings: parseDrawings(operation.drawings), ...defaults };
  }
  if (operation.kind === "acceptView") {
    const view = operation.view;
    const invalid = () => new Error("Некорректный прямой вид для принятия · invalid_chart_accept_view.");
    if (!keys(operation, ["kind", "instrumentId", "view"]) || !integer(operation.instrumentId, 1, 2147483647) || !record(view) || !keys(view, ["timeframe", "from", "to", "priceRange"])
      || !CHART_TIMEFRAMES.includes(view.timeframe) || !integer(view.from, 0, 4_102_444_800) || !integer(view.to, 0, 4_102_444_800) || view.from >= view.to || view.priceRange !== null
      || bucketAt(view.from, view.timeframe) !== view.from || bucketAt(view.to, view.timeframe) !== view.to) throw invalid();
    const count = bucketDistance(view.from, view.to, view.timeframe);
    if (count < 1 || count > 1000 || view.to - view.from > 1830 * 86400) throw invalid();
    return { kind: "acceptView", instrumentId: operation.instrumentId, view: { timeframe: view.timeframe, from: view.from, to: view.to, priceRange: null } };
  }
  if (operation.kind === "indicators") {
    if (!keys(operation, ["kind", "indicators"])) throw invalidIndicators();
    return { kind: "indicators", indicators: parseWorkspaceIndicators(operation.indicators) };
  }
  if (operation.kind === "rsiPanelRatio") {
    if (!keys(operation, ["kind", "rsiPanelRatio"])) throw new Error("Некорректное изменение высоты RSI · invalid_chart_rsi_panel_ratio.");
    return { kind: "rsiPanelRatio", rsiPanelRatio: parseRsiPanelRatio(operation.rsiPanelRatio) };
  }
  return operation;
}
function isView(value: unknown): value is ChartWorkspaceView {
  if (!record(value) || !CHART_TIMEFRAMES.includes(value.timeframe as ChartTimeframe)) return false;
  if (!(value.from === null && value.to === null) && !(typeof value.from === "number" && typeof value.to === "number" && Number.isSafeInteger(value.from) && Number.isSafeInteger(value.to) && value.from >= 0 && value.from < value.to && value.to <= 4_102_444_800)) return false;
  const price = value.priceRange;
  return price === null || (record(price) && typeof price.min === "number" && typeof price.max === "number" && Number.isFinite(price.min) && Number.isFinite(price.max) && price.min < price.max);
}
export function parseChartWorkspace(value: unknown): ChartWorkspace {
  if (!record(value) || !Number.isSafeInteger(value.revision) || Number(value.revision) < 0
    || !(value.selectedInstrumentId === null || identity(value.selectedInstrumentId)) || !Array.isArray(value.pins) || value.pins.length > MAX_CHART_PINS
    || !record(value.views) || Object.keys(value.views).length > MAX_CHART_VIEWS) throw new Error("Некорректное рабочее место графика.");
  const ids = new Set<number>();
  for (const pin of value.pins as unknown[]) {
    if (!record(pin) || !identity(pin.instrumentId) || ids.has(pin.instrumentId) || !(pin.color === null || (typeof pin.color === "string" && /^#(?:[0-9a-f]{3}|[0-9a-f]{6})$/i.test(pin.color)))) throw new Error("Некорректный список закреплённых инструментов.");
    ids.add(pin.instrumentId);
  }
  for (const [key, view] of Object.entries(value.views)) if (!/^[1-9]\d*$/.test(key) || !isView(view)) throw new Error("Некорректный сохранённый вид графика.");
  const indicators = Object.hasOwn(value, "indicators") ? parseWorkspaceIndicators(value.indicators) : [];
  const rsiPanelRatio = Object.hasOwn(value, "rsiPanelRatio") ? parseRsiPanelRatio(value.rsiPanelRatio) : DEFAULT_RSI_PANEL_RATIO;
  const zoomTimeframe = Object.hasOwn(value, "zoomTimeframe") ? parseZoom(value.zoomTimeframe) : "1m";
  const stored = Object.hasOwn(value, "drawingsByInstrument") ? value.drawingsByInstrument : {};
  if (!record(stored)) throw invalidDrawings();
  const drawingsByInstrument: Record<string, ChartDrawing[]> = {};
  let total = 0;
  for (const [key, items] of Object.entries(stored)) {
    if (!identity(Number(key)) || String(Number(key)) !== key || !Array.isArray(items) || !items.length) throw invalidDrawings();
    total += items.length;
    if (total > MAX_CHART_DRAWINGS) throw invalidDrawings();
    drawingsByInstrument[key] = parseDrawings(items);
  }
  const drawingDefaults = Object.hasOwn(value, "drawingDefaults") ? parseDefaults(value.drawingDefaults) : {};
  return { ...value, indicators, rsiPanelRatio, zoomTimeframe, drawingsByInstrument, drawingDefaults } as unknown as ChartWorkspace;
}
class WorkspaceConflict extends Error {}
async function boundedWorkspaceJson(response: Response, maxBytes: number, signal: AbortSignal): Promise<unknown> {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("Пустой ответ рабочего места графика.");
  const buffer = new Uint8Array(maxBytes); let bytes = 0;
  const abort = () => { void reader.cancel().catch(() => { /* The owning request reports abort, including an already-cancelled fetch reader. */ }); };
  signal.addEventListener("abort", abort, { once: true });
  if (signal.aborted) abort();
  try {
    for (;;) {
      signal.throwIfAborted();
      const part = await reader.read();
      signal.throwIfAborted();
      if (part.done) break;
      if (bytes + part.value.byteLength > maxBytes) { await reader.cancel(); throw new Error("Ответ рабочего места превышает лимит размера."); }
      buffer.set(part.value, bytes); bytes += part.value.byteLength;
    }
    return JSON.parse(new TextDecoder().decode(buffer.subarray(0, bytes))) as unknown;
  } finally { signal.removeEventListener("abort", abort); reader.releaseLock(); }
}
async function workspaceHttpError(response: Response, description: string, signal: AbortSignal): Promise<never> {
  let code = "";
  try {
    const body = await boundedWorkspaceJson(response, 4096, signal);
    if (record(body) && typeof body.error === "string" && /^[a-z0-9_]{1,80}$/.test(body.error)) code = ` · ${body.error}`;
  } catch { /* Keep HTTP status for a non-JSON or oversized error response. */ }
  signal.throwIfAborted();
  throw new Error(`${description}: HTTP ${response.status}${code}.`);
}
export async function getChartWorkspace(signal: AbortSignal): Promise<ChartWorkspace> {
  signal.throwIfAborted();
  const response = await apiFetch("/v1/chart/workspace", { signal });
  if (!response.ok) return workspaceHttpError(response, "Рабочее место недоступно", signal);
  const workspace = parseChartWorkspace(await boundedWorkspaceJson(response, MAX_WORKSPACE_RESPONSE_BYTES, signal));
  signal.throwIfAborted(); return workspace;
}
export async function patchChartWorkspace(revision: number, operation: ChartWorkspaceOperation, signal: AbortSignal): Promise<ChartWorkspace> {
  signal.throwIfAborted();
  operation = checkedOperation(operation);
  const response = await apiFetch("/v1/chart/workspace", { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ revision, operation }), signal });
  if (response.status === 409) { await response.body?.cancel(); signal.throwIfAborted(); throw new WorkspaceConflict("Рабочее место изменено в другой вкладке (HTTP 409). Повторите принятие явно, чтобы прочитать актуальную версию."); }
  if (!response.ok) return workspaceHttpError(response, "Не удалось сохранить график", signal);
  const workspace = parseChartWorkspace(await boundedWorkspaceJson(response, MAX_WORKSPACE_RESPONSE_BYTES, signal));
  signal.throwIfAborted(); return workspace;
}
/** Explicit one-shot acceptance: one bounded GET and one PATCH, no queue, cache or automatic replay.
 * Owns only the current workspace response until completion/abort; returns the authoritative ACK. */
export async function acceptChartWorkspaceView(instrumentId: number, view: ChartAcceptedView, signal: AbortSignal): Promise<ChartWorkspace> {
  const operation = checkedOperation({ kind: "acceptView", instrumentId, view });
  const workspace = await getChartWorkspace(signal);
  signal.throwIfAborted();
  return patchChartWorkspace(workspace.revision, operation, signal);
}
function applyOperation(workspace: ChartWorkspace, operation: ChartWorkspaceOperation): ChartWorkspace {
  if (operation.kind === "zoomTimeframe") return { ...workspace, zoomTimeframe: operation.zoomTimeframe };
  if (operation.kind === "drawings") {
    const drawingsByInstrument = { ...workspace.drawingsByInstrument };
    if (operation.drawings.length) drawingsByInstrument[operation.instrumentId] = operation.drawings;
    else delete drawingsByInstrument[operation.instrumentId];
    return { ...workspace, drawingsByInstrument, drawingDefaults: { ...workspace.drawingDefaults, ...operation.defaults } };
  }
  if (operation.kind === "select") return { ...workspace, selectedInstrumentId: operation.instrumentId };
  if (operation.kind === "pins") return { ...workspace, pins: operation.pins };
  if (operation.kind === "indicators") return { ...workspace, indicators: operation.indicators };
  if (operation.kind === "rsiPanelRatio") return { ...workspace, rsiPanelRatio: operation.rsiPanelRatio };
  if (operation.kind === "acceptView") return { ...workspace, selectedInstrumentId: operation.instrumentId, views: { ...workspace.views, [operation.instrumentId]: operation.view } };
  return { ...workspace, views: { ...workspace.views, [operation.instrumentId]: operation.view } };
}
const address = (operation: ChartWorkspaceOperation) => operation.kind === "view" || operation.kind === "drawings" ? `${operation.kind}:${operation.instrumentId}` : operation.kind;
const message = (error: unknown) => error instanceof Error ? error.message : "Не удалось сохранить рабочее место.";

/** Page-owned document and serialized revision writer. Pending changes are coalesced per address
 * Drawing addresses cover server or optimistic keys (500 each), up to seven
 * defaults-only writes and an in-flight predecessor.
 * Views are capped at 500, pins at 100, indicators at 8 and 8 KiB. Stop aborts reads/writes
 * and releases the queue; a later start reads authoritative state after an uncertain PATCH. */
export class ChartWorkspaceClient {
  private state: WorkspaceState = { kind: "loading", workspace: null, error: null, saveError: null, notice: null, saving: false, generation: 0 };
  private server: ChartWorkspace | null = null;
  private queue: ChartWorkspaceOperation[] = [];
  private readonly listeners = new Set<() => void>();
  private controller: AbortController | undefined;
  private epoch = 0;
  private running = false;
  private writing = false;
  subscribe = (listener: () => void): (() => void) => { this.listeners.add(listener); return () => this.listeners.delete(listener); };
  snapshot = (): WorkspaceState => this.state;
  private publish(patch: Partial<WorkspaceState>): void { this.state = { ...this.state, ...patch }; for (const listener of this.listeners) listener(); }
  start = (): void => { this.running = true; void this.reload(); };
  stop = (): void => { this.running = false; this.epoch += 1; this.controller?.abort(); this.controller = undefined; this.queue = []; this.server = null; this.writing = false; };
  dismissNotice = (): void => this.publish({ notice: null });
  reload = async (notice: string | null = null): Promise<void> => {
    const epoch = ++this.epoch;
    this.controller?.abort(); const controller = new AbortController(); this.controller = controller;
    this.queue = []; this.writing = false;
    this.publish({ kind: "loading", error: null, saveError: null, saving: false, notice });
    try {
      const workspace = await getChartWorkspace(controller.signal);
      if (epoch !== this.epoch || !this.running) return;
      this.server = workspace;
      this.publish({ kind: "ready", workspace, generation: this.state.generation + 1 });
    } catch (error) {
      if (epoch === this.epoch && this.running && !controller.signal.aborted) this.publish({ kind: "error", error: message(error) });
    }
  };
  update = (operation: ChartWorkspaceOperation): void => {
    if (this.state.kind !== "ready" || !this.server) return;
    try { operation = checkedOperation(operation); } catch (error) { this.publish({ saveError: message(error) }); return; }
    const current = this.state.workspace!;
    if (operation.kind === "zoomTimeframe" && current.zoomTimeframe === operation.zoomTimeframe) return;
    if (operation.kind === "drawings") {
      const previous = current.drawingsByInstrument?.[operation.instrumentId] ?? [];
      if (!Object.keys(operation.defaults ?? {}).length && JSON.stringify(previous) === JSON.stringify(operation.drawings)) return;
      const total = Object.values(current.drawingsByInstrument ?? {}).reduce((n, items) => n + items.length, 0);
      if (total - previous.length + operation.drawings.length > MAX_CHART_DRAWINGS) {
        this.publish({ saveError: "Достигнут лимит 500 рисунков рабочего места." }); return;
      }
    }
    if (operation.kind === "view" && JSON.stringify(current.views[operation.instrumentId]) === JSON.stringify(operation.view)) return;
    if (operation.kind === "select" && current.selectedInstrumentId === operation.instrumentId) return;
    if (operation.kind === "acceptView" && current.selectedInstrumentId === operation.instrumentId && JSON.stringify(current.views[operation.instrumentId]) === JSON.stringify(operation.view)) return;
    if (operation.kind === "indicators" && JSON.stringify(current.indicators) === JSON.stringify(operation.indicators)) return;
    if (operation.kind === "rsiPanelRatio" && current.rsiPanelRatio === operation.rsiPanelRatio) return;
    if ((operation.kind === "pins" && operation.pins.length > MAX_CHART_PINS) || ((operation.kind === "view" || operation.kind === "acceptView") && !current.views[operation.instrumentId] && Object.keys(current.views).length >= MAX_CHART_VIEWS)) {
      this.publish({ saveError: operation.kind === "pins" ? "Можно закрепить не более 100 инструментов." : "Достигнут лимит 500 сохранённых видов инструмента." }); return;
    }
    const firstPending = this.writing ? 1 : 0;
    const operationAddress = address(operation);
    const index = this.queue.findIndex((pending, i) => i >= firstPending && address(pending) === operationAddress);
    if (operation.kind === "drawings") {
      // Keep removals before additions that use the freed capacity. An unsent
      // create followed by delete must not accumulate empty instrument keys.
      const base = this.writing ? applyOperation(this.server, this.queue[0]!) : this.server;
      // Only the latest pending writer owns each global style, even when a
      // deletion moves ahead of a different instrument to free capacity.
      const defaults: ChartDrawingDefaults = {};
      const pending: ChartWorkspaceOperation[] = [];
      for (const item of this.queue.slice(firstPending)) {
        if (item.kind !== "drawings") { pending.push(item); continue; }
        if (item.instrumentId === operation.instrumentId) { Object.assign(defaults, item.defaults); continue; }
        const remaining = { ...item.defaults };
        for (const kind of drawingKinds) if (operation.defaults?.[kind]) delete remaining[kind];
        if (Object.keys(remaining).length) pending.push({ ...item, defaults: remaining });
        else if (item.drawings.length || base.drawingsByInstrument?.[item.instrumentId]) pending.push({ kind: "drawings", instrumentId: item.instrumentId, drawings: item.drawings });
      }
      Object.assign(defaults, operation.defaults);
      if (Object.keys(defaults).length) operation = { ...operation, defaults };
      const savedCount = base.drawingsByInstrument?.[operation.instrumentId]?.length ?? 0;
      if (operation.drawings.length < savedCount) pending.unshift(operation);
      else if (operation.drawings.length || Object.keys(defaults).length) pending.push(operation);
      this.queue = [...this.queue.slice(0, firstPending), ...pending];
    } else if (index >= 0) {
      this.queue[index] = operation;
      // A failed predecessor is mutable again. Replace its first slot and
      // remove every older duplicate, preserving the in-flight slot and the
      // order of unrelated addresses; retry remains an explicit user action.
      this.queue = this.queue.filter((pending, i) => i <= index || address(pending) !== operationAddress);
    } else this.queue.push(operation);
    this.publish({ workspace: this.queue.reduce(applyOperation, this.server) });
    if (!this.state.saveError) void this.flush();
  };
  retry = (): void => { this.publish({ saveError: null }); void this.flush(); };
  private async flush(): Promise<void> {
    if (this.writing || !this.running || !this.server || this.queue.length === 0 || this.state.saveError || this.state.kind !== "ready") return;
    const epoch = this.epoch;
    this.writing = true; this.publish({ saving: true });
    try {
      while (this.queue.length > 0 && this.running && epoch === this.epoch) {
        const operation = this.queue[0]!;
        const controller = new AbortController(); this.controller = controller;
        const saved = await patchChartWorkspace(this.server.revision, operation, controller.signal);
        if (epoch !== this.epoch || !this.running) return;
        this.server = saved; this.queue.shift();
        this.publish({ workspace: this.queue.reduce(applyOperation, saved) });
      }
    } catch (error) {
      if (epoch !== this.epoch || !this.running) return;
      if (error instanceof WorkspaceConflict) {
        await this.reload("Рабочее место изменено в другой вкладке. Загружена актуальная версия; несохранённые изменения не перезаписали её.");
      } else this.publish({ saveError: message(error) });
    } finally {
      if (epoch === this.epoch) { this.writing = false; this.publish({ saving: false }); }
    }
  }
}
export function useChartWorkspace() {
  const [client] = useState(() => new ChartWorkspaceClient());
  const state = useSyncExternalStore(client.subscribe, client.snapshot, client.snapshot);
  useEffect(() => { client.start(); return client.stop; }, [client]);
  return { ...state, client };
}
