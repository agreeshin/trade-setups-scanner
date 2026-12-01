import { bucketAt, isChartBar, shiftBucket, type ChartBar, type ChartTimeframe } from "./chart-api";
import { apiFetch, PLATFORM_URL } from "./platform-api";

export const MAX_LIVE_CANDLES = 256;
export const MAX_LIVE_FRAME_BYTES = 256 * 1024;
export interface ChartLiveContext { instrumentId: number; timeframe: ChartTimeframe }
export interface ChartLiveCandle extends ChartBar { confirmed: boolean; complete: boolean }
/** Internal event boundary. Only decodeChartLiveFrame and the platform path below depend on
 * the provisional wire schema. Every connection must reconcile a fresh snapshot first. */
export type ChartLiveEvent =
  | (ChartLiveContext & { kind: "snapshot"; closedThrough: number; candles: ChartLiveCandle[] })
  | (ChartLiveContext & { kind: "candle"; candle: ChartLiveCandle })
  | (ChartLiveContext & { kind: "status"; status: "live" | "stale" | "unavailable"; reason?: string });
export interface ChartLiveStatus { kind: "paused" | "connecting" | "live" | "stale" | "unavailable"; incomplete?: boolean; detail?: string }
export type ChartLiveTransport = (context: ChartLiveContext, signal: AbortSignal, receive: (event: ChartLiveEvent) => void, activity: () => void) => Promise<void>;

class LiveProtocolError extends Error { readonly retryable = false; }
const record = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const protocol = (): never => { throw new LiveProtocolError("Некорректный контракт live-потока."); };
function candle(raw: unknown, timeframe: ChartTimeframe): ChartLiveCandle {
  if (!isChartBar(raw) || !record(raw) || typeof raw.confirmed !== "boolean" || typeof raw.complete !== "boolean"
    || raw.openAt < 0 || bucketAt(raw.openAt, timeframe) !== raw.openAt || raw.closeAt !== shiftBucket(raw.openAt, timeframe, 1)) return protocol();
  return { openAt: raw.openAt, closeAt: raw.closeAt, open: raw.open, high: raw.high, low: raw.low, close: raw.close, volume: raw.volume, turnover: raw.turnover, confirmed: raw.confirmed, complete: raw.complete };
}
export function decodeChartLiveFrame(event: string, data: string, context: ChartLiveContext): ChartLiveEvent {
  if (new TextEncoder().encode(data).byteLength > MAX_LIVE_FRAME_BYTES) return protocol();
  let body: unknown;
  try { body = JSON.parse(data); } catch { return protocol(); }
  if (!record(body) || body.instrumentId !== context.instrumentId || body.timeframe !== context.timeframe) return protocol();
  if (event === "snapshot") {
    if (!Number.isSafeInteger(body.closedThrough) || Number(body.closedThrough) < 0 || bucketAt(Number(body.closedThrough), context.timeframe) !== body.closedThrough
      || !Array.isArray(body.candles) || body.candles.length > MAX_LIVE_CANDLES) return protocol();
    const closedThrough = Number(body.closedThrough); const candles = body.candles.map((item) => candle(item, context.timeframe));
    if (candles.some((item, index) => (index > 0 && candles[index - 1]!.openAt >= item.openAt)
      || (item.confirmed ? item.closeAt > closedThrough : item.openAt < closedThrough))) return protocol();
    return { ...context, kind: "snapshot", closedThrough, candles };
  }
  if (event === "candle") return { ...context, kind: "candle", candle: candle(body.candle, context.timeframe) };
  if (event === "status" && ["live", "stale", "unavailable"].includes(String(body.status))
    && (body.reason === undefined || (typeof body.reason === "string" && body.reason.length <= 160))) {
    return { ...context, kind: "status", status: body.status as "live" | "stale" | "unavailable", ...(typeof body.reason === "string" ? { reason: body.reason } : {}) };
  }
  return protocol();
}

/** Authenticated platform only, no exchange/market-data URL and no transparent redirects. */
export const streamChartLive: ChartLiveTransport = async (context, signal, receive, activity) => {
  if (new URL(PLATFORM_URL || location.origin, location.href).origin !== location.origin) throw new LiveProtocolError("Live-поток требует API того же origin.");
  const query = new URLSearchParams({ instrumentId: String(context.instrumentId), timeframe: context.timeframe });
  const response = await apiFetch(`/v1/chart/live?${query}`, { signal, cache: "no-store", redirect: "error", headers: { Accept: "text/event-stream" } });
  if (!response.ok) {
    const error = `Live-поток недоступен: HTTP ${response.status}.`;
    if (response.status >= 400 && response.status < 500) throw new LiveProtocolError(error);
    throw new Error(error);
  }
  if (!response.headers.get("content-type")?.startsWith("text/event-stream") || !response.body) return protocol();
  const reader = response.body.getReader(); const decoder = new TextDecoder("utf-8", { fatal: true }); let buffer = "";
  const cancel = () => { void reader.cancel().catch(() => { /* Reader may already be errored by fetch abort. */ }); };
  signal.addEventListener("abort", cancel, { once: true });
  try {
    while (!signal.aborted) {
      const chunk = await reader.read();
      if (chunk.done) break;
      if (chunk.value.byteLength > MAX_LIVE_FRAME_BYTES) return protocol();
      activity(); buffer = (buffer + decoder.decode(chunk.value, { stream: true })).replace(/\r\n/g, "\n");
      let end: number;
      while ((end = buffer.indexOf("\n\n")) >= 0) {
        const frame = buffer.slice(0, end); buffer = buffer.slice(end + 2);
        if (new TextEncoder().encode(frame).byteLength > MAX_LIVE_FRAME_BYTES) return protocol();
        let event = "message"; const lines: string[] = [];
        for (const line of frame.split("\n")) {
          if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:")) lines.push(line.slice(5).replace(/^ /, ""));
          else if (line && !line.startsWith(":") && !line.startsWith("id:") && !line.startsWith("retry:")) return protocol();
        }
        if (lines.length) receive(decodeChartLiveFrame(event, lines.join("\n"), context));
        else if (event !== "message") return protocol();
        if (signal.aborted) return;
      }
      if (new TextEncoder().encode(buffer).byteLength > MAX_LIVE_FRAME_BYTES) return protocol();
    }
  } finally { signal.removeEventListener("abort", cancel); cancel(); reader.releaseLock(); }
};

/** Display-only latest-source values: one map entry per key, never cumulative addition.
 * One client/context owns <=256 entries and one closed watermark, not a response history. */
export class ChartLiveBook {
  private entries = new Map<number, ChartLiveCandle>();
  private closedThrough = 0;
  private newest = 0;
  get size(): number { return this.entries.size; }
  get(at: number): ChartLiveCandle | undefined { return this.entries.get(at); }
  values(): ChartLiveCandle[] { return [...this.entries.values()].sort((a, b) => a.openAt - b.openAt); }
  clear(): void { this.entries.clear(); this.closedThrough = 0; this.newest = 0; }
  reconcile(event: Extract<ChartLiveEvent, { kind: "snapshot" }>): void {
    if (event.closedThrough < this.closedThrough) throw new LiveProtocolError("Снимок live-потока отстаёт от уже подтверждённых закрытий.");
    this.entries.clear(); this.closedThrough = event.closedThrough; this.newest = 0;
    for (const entry of event.candles) { this.entries.set(entry.openAt, entry); this.newest = Math.max(this.newest, entry.openAt); }
  }
  upsert(entry: ChartLiveCandle): boolean {
    const previous = this.entries.get(entry.openAt);
    if (!entry.confirmed && (entry.openAt < this.closedThrough || entry.openAt < this.newest || previous?.confirmed)) return false;
    if (entry.confirmed) this.closedThrough = Math.max(this.closedThrough, entry.closeAt);
    if (previous && Object.keys(entry).every((key) => entry[key as keyof ChartLiveCandle] === previous[key as keyof ChartLiveCandle])) return false;
    this.entries.set(entry.openAt, entry); this.newest = Math.max(this.newest, entry.openAt);
    if (this.entries.size > MAX_LIVE_CANDLES) this.entries.delete(Math.min(...this.entries.keys()));
    return this.entries.has(entry.openAt);
  }
}
interface LiveCallbacks { snapshot: (candles: readonly ChartLiveCandle[]) => void; candle: (candle: ChartLiveCandle) => void; status: (status: ChartLiveStatus) => void }
/** One fetch/reader, one retry timer and one liveness timer per active chart. Dispose severs
 * callbacks as well as aborting I/O, so a late/uncancellable transport cannot retain the chart. */
export class ChartLiveClient {
  readonly book = new ChartLiveBook();
  private callbacks: LiveCallbacks | undefined;
  private controller: AbortController | undefined;
  private retryTimer: ReturnType<typeof setTimeout> | undefined;
  private idleTimer: ReturnType<typeof setTimeout> | undefined;
  private stopped = true;
  private reconciled = false;
  private attempts = 0;
  private status: ChartLiveStatus = { kind: "paused" };
  constructor(private readonly context: ChartLiveContext, callbacks: LiveCallbacks, private readonly transport: ChartLiveTransport = streamChartLive) { this.callbacks = callbacks; }
  start(): void {
    if (!this.stopped || !this.callbacks) return;
    this.stopped = false;
    if (this.context.timeframe !== "1m" && this.context.timeframe !== "5m") { this.setStatus({ kind: "unavailable", detail: "Live для этого таймфрейма ещё недоступен." }); return; }
    void this.connect();
  }
  dispose(): void {
    this.stopped = true; this.controller?.abort(); this.controller = undefined;
    clearTimeout(this.retryTimer); clearTimeout(this.idleTimer); this.retryTimer = undefined; this.idleTimer = undefined;
    this.callbacks = undefined; this.book.clear(); this.reconciled = false;
  }
  private setStatus(next: ChartLiveStatus): void {
    if (this.status.kind !== next.kind || this.status.detail !== next.detail || this.status.incomplete !== next.incomplete) { this.status = next; this.callbacks?.status(next); }
  }
  private async connect(): Promise<void> {
    if (this.stopped) return;
    this.reconciled = false; const controller = new AbortController(); this.controller = controller;
    this.setStatus({ kind: this.attempts ? "stale" : "connecting" });
    const current = () => !this.stopped && this.controller === controller && !controller.signal.aborted;
    const activity = () => {
      if (!current()) return;
      clearTimeout(this.idleTimer);
      this.idleTimer = setTimeout(() => { this.setStatus({ kind: this.reconciled ? "stale" : "unavailable", detail: "Нет свежих сообщений источника." }); controller.abort(); }, 45_000);
    };
    activity();
    try {
      await this.transport(this.context, controller.signal, (event) => {
        if (!current()) return;
        if (event.instrumentId !== this.context.instrumentId || event.timeframe !== this.context.timeframe) return protocol();
        activity();
        if (event.kind === "status") {
          if (event.status !== "live") { this.reconciled = false; this.setStatus({ kind: event.status, ...(event.reason ? { detail: event.reason } : {}) }); }
          else if (!this.reconciled) this.setStatus({ kind: "connecting", detail: "Сверка снимка после восстановления…" });
          return;
        }
        if (event.kind === "snapshot") {
          this.book.reconcile(event); this.callbacks?.snapshot(event.candles); this.reconciled = true; this.attempts = 0;
          this.setStatus({ kind: "live", incomplete: event.candles.some((entry) => !entry.complete) }); return;
        }
        if (!this.reconciled) throw new LiveProtocolError("Нужен снимок до возобновления live-событий.");
        if (this.book.upsert(event.candle)) { this.callbacks?.candle(event.candle); this.setStatus({ kind: "live", incomplete: !event.candle.complete }); }
      }, activity);
      if (!this.stopped) this.setStatus({ kind: this.reconciled ? "stale" : "unavailable", detail: "Соединение с источником прервано." });
    } catch (error) {
      if (this.stopped) return;
      const terminal = error instanceof LiveProtocolError;
      this.setStatus({ kind: terminal || !this.reconciled ? "unavailable" : "stale", detail: error instanceof Error ? error.message.slice(0, 160) : "Live-поток недоступен." });
      if (terminal) return;
    } finally { clearTimeout(this.idleTimer); this.idleTimer = undefined; controller.abort(); if (this.controller === controller) this.controller = undefined; }
    if (!this.stopped) this.retryTimer = setTimeout(() => { this.retryTimer = undefined; void this.connect(); }, Math.min(30_000, 1_000 * 2 ** Math.min(this.attempts++, 5)));
  }
}
