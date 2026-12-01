import Fastify from "fastify";
import type { Kysely } from "kysely";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { MarketDataDB } from "../../src/db/schema.js";
import { createApiKeyGuard } from "../../src/auth.js";
import { ChartLiveHub, LIVE_MAX_VIEWS, LIVE_VIEW_TTL_MS, type LiveUpdate } from "../../src/ingest/chart-live.js";
import { parseLiveUpdates } from "../../src/ingest/websocket.js";
import { registerChartLive } from "../../src/routes/chart-live.js";

const START = Date.UTC(2026, 11, 1, 10);
const SYMBOL = "BTCUSDT";
const hubs: ChartLiveHub[] = [];
function make(now: () => number) { const hub = new ChartLiveHub(now); hubs.push(hub); hub.setActive(true); hub.lease(1, SYMBOL); return hub; }
function update(volume = "8", confirmed = false, offset = 0, timestamp = START + 10_000): LiveUpdate {
  return { bar: { openTime: new Date(START + offset), open: "1.000000000000000001", high: "3", low: "1",
    close: "2", volume, quoteTurnover: volume }, confirmed, sourceAtMs: timestamp };
}
afterEach(() => { for (const hub of hubs.splice(0)) hub.close(); vi.useRealTimers(); });

describe("display-only raw live snapshots", () => {
  it("replaces cumulative volume, confirms one key, rejects reopening and creates the next real minute", () => {
    let now = START + 30_000;
    const hub = make(() => now);
    expect(hub.update(SYMBOL, update())).toBe(true);
    expect(hub.update(SYMBOL, update("11", false, 0, START + 20_000))).toBe(true);
    expect(hub.snapshot(1).minutes).toHaveLength(1);
    expect(hub.snapshot(1).minutes[0]?.volume).toBe("11");
    now = START + 59_000; hub.snapshot(1);
    now = START + 60_000;
    expect(hub.update(SYMBOL, update("12", true, 0, now))).toBe(true);
    expect(hub.update(SYMBOL, update("13", false, 0, now + 1))).toBe(false);
    expect(hub.snapshot(1).minutes[0]).toMatchObject({ confirmed: true, volume: "12" });
    now += 10_000;
    expect(hub.update(SYMBOL, update("2", false, 60_000, now))).toBe(true);
    expect(hub.snapshot(1).minutes.map((row) => row.volume)).toEqual(["12", "2"]);
  });
  it("rejects malformed, stale, out-of-order and regressing cumulative updates without mutation", () => {
    const hub = make(() => START + 30_000);
    hub.update(SYMBOL, update());
    const before = hub.snapshot(1);
    for (const item of [update("9", false, 0, START), update("7", false, 0, START + 20_000),
      update("9", false, -10 * 60_000), update("9", false, 60_000),
      { ...update(), bar: { ...update().bar, high: "0" } }]) expect(hub.update(SYMBOL, item)).toBe(false);
    expect(hub.snapshot(1)).toEqual(before);
    expect(() => hub.update(SYMBOL, { ...update(), bar: { ...update().bar, volume: "NaN" } })).toThrow("decimal");
  });
  it("marks disconnect stale immediately and requires a new actual update after ACK", () => {
    const hub = make(() => START + 30_000);
    expect(hub.snapshot(1).status).toBe("unavailable");
    hub.update(SYMBOL, update());
    expect(hub.snapshot(1).status).toBe("fresh");
    hub.connection([SYMBOL], false);
    expect(hub.snapshot(1)).toMatchObject({ status: "stale", reason: "source_disconnected" });
    hub.connection([SYMBOL], true);
    expect(hub.snapshot(1).status).toBe("stale");
    hub.update(SYMBOL, update("9", false, 0, START + 21_000));
    expect(hub.snapshot(1).status).toBe("fresh");
    hub.setActive(false);
    expect(hub.snapshot(1)).toMatchObject({ status: "unavailable", reason: "ingest_disabled" });
  });
  it("bounds views and minutes and actively expires forgotten leases without another read", async () => {
    vi.useFakeTimers(); vi.setSystemTime(START + 30_000);
    const hub = make(Date.now);
    for (let id = 2; id <= LIVE_MAX_VIEWS; id++) expect(hub.lease(id, `S${id}USDT`)).toBe(true);
    expect(hub.lease(LIVE_MAX_VIEWS + 1, "OVERUSDT")).toBe(false);
    for (let minute = 0; minute < 20; minute++) {
      vi.setSystemTime(START + minute * 60_000 + 30_000);
      hub.lease(1, SYMBOL);
      hub.update(SYMBOL, update("1", false, minute * 60_000, Date.now()));
      expect(hub.diagnostics().minutes).toBeLessThanOrEqual(10);
    }
    await vi.advanceTimersByTimeAsync(LIVE_VIEW_TTL_MS + 1000);
    expect(hub.diagnostics()).toEqual({ views: 0, minutes: 0 });
    hub.close(); expect(vi.getTimerCount()).toBe(0);
  });
  it("validates the Bybit live envelope without touching the closed parser", () => {
    const row = { confirm: false, interval: "1", start: START, end: START + 59_999,
      open: "1", high: "2", low: "1", close: "2", volume: "8", turnover: "9" };
    const message = { topic: `kline.1.${SYMBOL}`, ts: START + 10_000, data: [row] };
    expect(parseLiveUpdates(JSON.stringify(message), new Set([SYMBOL]), START + 20_000)[0]?.update.confirmed).toBe(false);
    expect(parseLiveUpdates(JSON.stringify(message), new Set(["OTHERUSDT"]), START + 20_000)).toEqual([]);
    for (const bad of [{ ...message, ts: "bad" }, { ...message, data: [{ ...row, confirm: "false" }] },
      { ...message, data: [{ ...row, start: START + 1 }] }, { ...message, data: [{ ...row, volume: "1e8" }] }])
      expect(() => parseLiveUpdates(JSON.stringify(bad), new Set([SYMBOL]), START + 20_000)).toThrow();
  });
  it("authenticates before DB/lease access and reads only one instrument on a new lease", async () => {
    const hub = make(() => START + 30_000);
    const lookup = vi.fn(() => Promise.resolve({ symbol: SYMBOL, category: "linear", code: "bybit" }));
    const db = { selectFrom: () => ({ innerJoin() { return this; }, select() { return this; }, where() { return this; }, executeTakeFirst: lookup }) } as unknown as Kysely<MarketDataDB>;
    const app = Fastify();
    registerChartLive(app, db, createApiKeyGuard(["test-key"]), hub);
    try {
      expect((await app.inject("/v1/chart/live?instrumentId=2")).statusCode).toBe(401);
      expect(lookup).not.toHaveBeenCalled();
      const request = { url: "/v1/chart/live?instrumentId=2", headers: { "x-api-key": "test-key" } };
      const response = await app.inject(request);
      expect(response.statusCode).toBe(200);
      expect(response.json<{ version: number; instrumentId: number }>()).toMatchObject({ version: 1, instrumentId: 2 });
      await app.inject(request); expect(lookup).toHaveBeenCalledTimes(1);
      expect((await app.inject({ ...request, url: "/v1/chart/live?instrumentId=0" })).statusCode).toBe(400);
    } finally { await app.close(); }
  });
});
