import { afterEach, describe, expect, it, vi } from "vitest";
import { ChartLiveBook, ChartLiveClient, decodeChartLiveFrame, MAX_LIVE_CANDLES, MAX_LIVE_FRAME_BYTES, streamChartLive, type ChartLiveCandle, type ChartLiveContext, type ChartLiveEvent, type ChartLiveStatus, type ChartLiveTransport } from "./chart-live";
import { bucketAt, CHART_TIMEFRAMES, shiftBucket, type ChartTimeframe } from "./chart-api";

const context = { instrumentId: 7, timeframe: "1m" as const };
const entry = (timeframe: ChartTimeframe = "1m", at = 60_000, patch: Partial<ChartLiveCandle> = {}): ChartLiveCandle => ({ openAt: at, closeAt: shiftBucket(at, timeframe, 1), open: "10", high: "14", low: "9", close: "11", volume: "8", turnover: "88", confirmed: false, complete: false, ...patch });
const snapshot = (ctx: ChartLiveContext = context, candles: ChartLiveCandle[] = [], closedThrough = 60_000): Extract<ChartLiveEvent, { kind: "snapshot" }> => ({ ...ctx, kind: "snapshot", closedThrough, candles });
const clients: ChartLiveClient[] = [];
afterEach(() => { for (const client of clients.splice(0)) client.dispose(); vi.useRealTimers(); vi.unstubAllGlobals(); });

describe("bounded live candle identity and close monotonicity", () => {
  it.each(["1m", "5m"] as const)("replaces preliminary1 -> preliminary2 -> confirm -> stale preliminary -> next %s candle", (tf) => {
    const book = new ChartLiveBook(); const ctx = { ...context, timeframe: tf }; book.reconcile(snapshot(ctx));
    const first = entry(tf); const second = { ...first, close: "12", volume: "11", turnover: "132" };
    expect(book.upsert(first)).toBe(true); expect(book.upsert(second)).toBe(true); expect(book.size).toBe(1); expect(book.get(first.openAt)?.volume).toBe("11");
    const confirmed = { ...second, confirmed: true, complete: true, close: "13", volume: "12" };
    expect(book.upsert(confirmed)).toBe(true); expect(book.upsert(first)).toBe(false); expect(book.upsert(confirmed)).toBe(false);
    expect(book.get(first.openAt)).toEqual(confirmed); expect(book.size).toBe(1);
    const next = entry(tf, first.closeAt); expect(book.upsert(next)).toBe(true); expect(book.size).toBe(2); expect(book.get(next.openAt)).toEqual(next);
  });
  it("evicts old entries without forgetting that older periods cannot reopen; clear releases the book", () => {
    const book = new ChartLiveBook(); book.reconcile(snapshot());
    for (let index = 0; index < MAX_LIVE_CANDLES * 3; index += 1) book.upsert(entry("1m", 60_000 + index * 60, { confirmed: true, complete: true }));
    expect(book.size).toBe(MAX_LIVE_CANDLES); expect(book.get(60_000)).toBeUndefined(); expect(book.upsert(entry())).toBe(false);
    expect(() => book.reconcile(snapshot())).toThrow("отстаёт"); book.clear(); expect(book.size).toBe(0);
  });
});

describe("isolated authenticated SSE boundary", () => {
  it("decodes only bounded matching-context frames and complete server-provided 5m OHLCV", () => {
    const ctx = { ...context, timeframe: "5m" as const }; const value = entry("5m");
    expect(decodeChartLiveFrame("candle", JSON.stringify({ ...ctx, candle: value }), ctx)).toEqual({ ...ctx, kind: "candle", candle: value });
    for (const [event, data] of [["unknown", "{}"], ["status", JSON.stringify({ ...ctx, status: "surprise" })], ["candle", JSON.stringify({ ...ctx, instrumentId: 9, candle: value })], ["candle", JSON.stringify({ ...ctx, candle: { ...value, closeAt: value.openAt + 60 } })], ["snapshot", JSON.stringify({ ...ctx, closedThrough: 60_000, candles: Array(MAX_LIVE_CANDLES + 1).fill(value) })], ["candle", "x".repeat(MAX_LIVE_FRAME_BYTES + 1)]]) {
      expect(() => decodeChartLiveFrame(event!, data!, ctx)).toThrow("контракт");
    }
  });
  it("uses same-origin credentials/platform header, parses split SSE and ignores heartbeat comments", async () => {
    const data = `: heartbeat\n\nevent: snapshot\ndata: ${JSON.stringify(snapshot())}\n\nevent: candle\ndata: ${JSON.stringify({ ...context, candle: entry() })}\n\n`;
    const encoded = new TextEncoder().encode(data); const receive = vi.fn<(event: ChartLiveEvent) => void>();
    const fetch = vi.fn(() => Promise.resolve(new Response(new ReadableStream({ start(controller) { controller.enqueue(encoded.slice(0, 27)); controller.enqueue(encoded.slice(27)); controller.close(); } }), { headers: { "content-type": "text/event-stream" } })));
    vi.stubGlobal("fetch", fetch); await streamChartLive(context, new AbortController().signal, receive, vi.fn());
    expect(fetch.mock.calls[0]).toMatchObject(["/v1/chart/live?instrumentId=7&timeframe=1m", { credentials: "same-origin", cache: "no-store", redirect: "error" }]);
    const init = (fetch.mock.calls[0] as unknown as [string, RequestInit])[1]; expect(new Headers(init.headers).get("x-platform-request")).toBe("1");
    expect(receive.mock.calls.map(([event]) => event.kind)).toEqual(["snapshot", "candle"]);
  });
  it("cancels the reader on abort and refuses an oversized unterminated frame", async () => {
    const cancel = vi.fn(); vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(new ReadableStream({ cancel }), { headers: { "content-type": "text/event-stream" } }))));
    const controller = new AbortController(); const task = streamChartLive(context, controller.signal, vi.fn(), vi.fn());
    await Promise.resolve(); await Promise.resolve(); controller.abort(); await task; expect(cancel).toHaveBeenCalledOnce();
    vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(new ReadableStream({ start(controller) { controller.enqueue(new TextEncoder().encode("x".repeat(MAX_LIVE_FRAME_BYTES + 1))); controller.close(); } }), { headers: { "content-type": "text/event-stream" } }))));
    await expect(streamChartLive(context, new AbortController().signal, vi.fn(), vi.fn())).rejects.toThrow("контракт");
  });
});

function clientFixture(ctx: ChartLiveContext = context) {
  const sessions: { signal: AbortSignal; receive: (event: ChartLiveEvent) => void; close: () => void }[] = [];
  const transport: ChartLiveTransport = (_context, signal, receive) => new Promise<void>((resolve) => { sessions.push({ signal, receive, close: resolve }); signal.addEventListener("abort", () => resolve(), { once: true }); });
  const callbacks = { snapshot: vi.fn(), candle: vi.fn(), status: vi.fn<(status: ChartLiveStatus) => void>() }; const client = new ChartLiveClient(ctx, callbacks, transport); clients.push(client); client.start();
  return { client, callbacks, sessions };
}
describe("live connection reconciliation and lifetime", () => {
  it.each(CHART_TIMEFRAMES)("subscribes, decodes and reconciles a rollover for %s", (timeframe) => {
    const ctx = { ...context, timeframe };
    const at = bucketAt(1_796_040_000, timeframe);
    const first = entry(timeframe, at);
    const f = clientFixture(ctx);
    const receive = (event: string, body: unknown) => f.sessions[0]!.receive(decodeChartLiveFrame(event, JSON.stringify(body), ctx));
    receive("snapshot", snapshot(ctx, [first], at));
    receive("candle", { ...ctx, candle: { ...first, volume: "11" } });
    expect(f.client.book.get(at)?.volume).toBe("11");
    const next = entry(timeframe, first.closeAt);
    receive("snapshot", snapshot(ctx, [next], next.openAt));
    expect(f.client.book.get(at)).toBeUndefined();
    receive("candle", { ...ctx, candle: first });
    expect(f.client.book.values()).toEqual([next]);
    expect(f.callbacks.status.mock.calls.at(-1)![0]).toEqual({ kind: "live", incomplete: true });
  });
  it("marks disconnect stale and reconciles snapshot before accepting events on reconnect", async () => {
    vi.useFakeTimers(); const f = clientFixture(); f.sessions[0]!.receive(snapshot()); f.sessions[0]!.receive({ ...context, kind: "candle", candle: entry() });
    f.sessions[0]!.close(); await vi.advanceTimersByTimeAsync(0); expect(f.callbacks.status.mock.calls.at(-1)![0].kind).toBe("stale");
    await vi.advanceTimersByTimeAsync(1000); expect(f.sessions).toHaveLength(2); expect(f.sessions[0]!.signal.aborted).toBe(true);
    const closed = entry("1m", 60_000, { confirmed: true, complete: true, volume: "11" });
    f.sessions[1]!.receive(snapshot(context, [closed, entry("1m", 60_060)], 60_060));
    expect(f.callbacks.snapshot).toHaveBeenCalledTimes(2); expect(f.client.book.get(60_000)?.volume).toBe("11");
    f.sessions[1]!.receive({ ...context, kind: "candle", candle: entry() }); expect(f.callbacks.candle).toHaveBeenCalledOnce();
    f.client.dispose(); expect(f.client.book.size).toBe(0); expect(f.sessions[1]!.signal.aborted).toBe(true); expect(vi.getTimerCount()).toBe(0);
    f.sessions[1]!.receive({ ...context, kind: "candle", candle: entry("1m", 60_120) }); expect(f.callbacks.candle).toHaveBeenCalledOnce();
  });
  it("does not claim live or resume a candle after stale status without a new snapshot", () => {
    const f = clientFixture(); f.sessions[0]!.receive(snapshot()); f.sessions[0]!.receive({ ...context, kind: "status", status: "stale", reason: "source_disconnected" });
    expect(f.callbacks.status.mock.calls.at(-1)![0].kind).toBe("stale"); f.sessions[0]!.receive({ ...context, kind: "status", status: "live" });
    expect(f.callbacks.status.mock.calls.at(-1)![0].kind).not.toBe("live"); expect(() => f.sessions[0]!.receive({ ...context, kind: "candle", candle: entry() })).toThrow("снимок");
    expect(f.callbacks.candle).not.toHaveBeenCalled();
  });
  it("expires a silent connection and releases retry/idle timers on disposal", async () => {
    vi.useFakeTimers(); const f = clientFixture(); f.sessions[0]!.receive(snapshot()); await vi.advanceTimersByTimeAsync(45_000);
    expect(f.sessions[0]!.signal.aborted).toBe(true); expect(f.callbacks.status.mock.calls.at(-1)![0].kind).toBe("stale");
    f.client.dispose(); await vi.advanceTimersByTimeAsync(100_000); expect(f.sessions).toHaveLength(1); expect(vi.getTimerCount()).toBe(0);
  });
});
