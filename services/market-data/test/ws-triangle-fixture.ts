import { once } from "node:events";
import { createInterface } from "node:readline";
import { WebSocketServer } from "ws";
import { buildApp } from "../src/app.js";
import { createDb } from "../src/db/db.js";
import { createMigrator } from "../src/db/migrator.js";
import { ensureInstrument } from "../src/storage/instruments.js";
import { setCollectionTarget } from "../src/ingest/continuous.js";
import { FreshCollector, DEFAULT_FRESH_OPTIONS } from "../src/ingest/fresh.js";
import { RealClock } from "../src/ingest/clock.js";
import { BybitClient } from "../src/ingest/bybit.js";
import { AdaptiveGate, DEFAULT_GATE_LIMITS } from "../src/ingest/gate.js";

const url = new URL(process.env.TEST_DATABASE_URL!);
if (url.hostname !== "127.0.0.1" || url.search || url.pathname !== "/triangle_ws_test") throw new Error("private fixture DB required");
const db = createDb(url.href);
// stdout is the line protocol with the Rust harness.
process.env.LOG_LEVEL = "silent";
const apiKey = "triangle-fixture";
const app = await buildApp({ db, apiKeys: [apiKey], openApiEnabled: false });
const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
const clock = new RealClock();
const watchdog = setTimeout(() => process.exit(1), 90_000);
const client = new BybitClient({ fetch: () => Promise.resolve({ status: 200, headers: new Map(), bodyText: '{"retCode":0,"result":{"list":[]}}' }) },
  new AdaptiveGate(DEFAULT_GATE_LIMITS, clock), clock);
let fresh: FreshCollector | undefined;
try {
  await once(server, "listening");
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("missing socket");
  const migration = await createMigrator(db).migrateToLatest();
  if (migration.error) throw new Error("fixture migration failed", { cause: migration.error });
  const id = await ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: "READY" });
  await setCollectionTarget(db, id, true);
  const origin = await app.listen({ host: "127.0.0.1", port: 0 });
  const subscribed = new Promise<import("ws").WebSocket>(resolve => server.once("connection", socket => socket.once("message", () => {
    socket.send(JSON.stringify({ op: "subscribe", req_id: "closed-1m", success: true }));
    resolve(socket);
  })));
  fresh = new FreshCollector(db, client, clock, { ...DEFAULT_FRESH_OPTIONS, ws: { ...DEFAULT_FRESH_OPTIONS.ws, url: `ws://127.0.0.1:${addr.port}` } }, () => undefined);
  await fresh.pollOnce();
  const socket = await subscribed;
  console.log("ready");
  let count = 0;
  for await (const line of createInterface({ input: process.stdin })) {
    const bar = JSON.parse(line) as { start: number };
    socket.send(JSON.stringify({ topic: "kline.1.READY", ts: Date.now(), data: [{ ...bar, end: bar.start + 59999,
      interval: "1", confirm: true, volume: "1", turnover: "0" }] }));
    count++;
    const deadline = Date.now() + 3000;
    while (fresh.diagnostics().committed < count && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 2));
    const stats = fresh.diagnostics();
    if (stats.received !== count || stats.inserted !== count || stats.retries) throw new Error("unexpected WS batch");
    const from = bar.start / 1000;
    const response = await fetch(`${origin}/v1/candles?instrumentId=${id}&fromUnix=${from}&toUnix=${from + 60}`, {
      headers: { "x-api-key": apiKey }, signal: AbortSignal.timeout(3000),
    });
    if (!response.ok) throw new Error(`candles HTTP ${response.status}`);
    const page = await response.json() as { candles: Record<string, unknown>[]; nextCursorUnix: number | null };
    const candle = page.candles[0];
    if (page.candles.length !== 1 || page.nextCursorUnix !== null || candle?.instrumentId !== id || candle.openTimeUnix !== from)
      throw new Error("unexpected candle identity or page");
    const { open, high, low, close, volume, quoteTurnover } = candle;
    const row = { open, high, low, close, volume, quoteTurnover };
    console.log(JSON.stringify({ row, id, start: bar.start, received: stats.lastReceivedAtMs, ack: stats.lastAckAtMs }));
  }
} finally {
  await fresh?.stop(); client.close();
  for (const socket of server.clients) socket.terminate();
  server.close(); await app.close(); await db.destroy();
  clearTimeout(watchdog);
}
