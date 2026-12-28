import { randomUUID } from "node:crypto";
import { sql } from "kysely";
import { it, expect, vi } from "vitest";
import { FreshCollector, DEFAULT_FRESH_OPTIONS } from "../../src/ingest/fresh.js";
import type { BybitClient } from "../../src/ingest/bybit.js";
import { RealClock } from "../../src/ingest/clock.js";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import { AggregationWorker, HistoryPageMemory, CatchupCapacity } from "../../src/aggregation/runtime.js";
import { DEFAULT_AGGREGATION_LIMITS } from "../../src/aggregation/storage.js";
import { setCollectionTargets } from "../../src/ingest/continuous.js";
import { ensureInstruments } from "../../src/storage/instruments.js";
import { ensureMonthPartitions } from "../../src/storage/partitions.js";
import * as candles from "../../src/storage/candles.js";

const url = process.env.AGGREGATION_LIVE_TEST_DATABASE_URL;
it.skipIf(!url || process.env.AGGREGATION_FRESH_LOAD !== "1")("publishes 848 simultaneous fresh closes on timer-driven lanes", async () => {
  const scoped = new URL(url!);
  expect(scoped.pathname).toMatch(/_test$/);
  const name = `burst_${randomUUID().replaceAll("-", "")}`;
  const root = createDb(url!);
  scoped.searchParams.set("options", `-c search_path=${name}`);
  const db = createDb(scoped.toString());
  const capacity = new CatchupCapacity(2), memory = new HistoryPageMemory();
  const pool = createDb(scoped.toString(), { prepareAggregationWrites: true, max: 14, statementTimeoutMs: 5000, onQueryPressure: () => capacity.pressure() });
  const end = Date.parse("2024-05-31T12:00:00Z") / 1000;
  let now = end + 60;
  const workers: AggregationWorker[] = [], errors: unknown[] = [];
  let collector: FreshCollector | undefined;
  const wait = async (ready: () => Promise<boolean>) => {
    const start = performance.now();
    while (!await ready()) {
      expect(errors).toEqual([]);
      if (performance.now() - start > 180000) throw new Error("Fresh aggregation did not converge");
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  };
  try {
    await sql`CREATE SCHEMA ${sql.id(name)}`.execute(root);
    const migration = await createMigrator(db).migrateToLatest();
    if (migration.error) throw new Error("Fresh load migration failed", { cause: migration.error });
    const instruments = await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" },
      Array.from({ length: 848 }, (_, i) => `LOAD${i}USDT`));
    const ids = instruments.map(r => r.id);
    await ensureMonthPartitions(db, new Date(end * 1000), new Date((end + 120) * 1000));
    const bar = (at: number) => ({ openTime: new Date(at * 1000), open: "10", high: "12", low: "9", close: "11", volume: "1", quoteTurnover: "11" });
    const batch = (at: number) => candles.insertCandleBatch(db, ids.map(instrumentId => ({ instrumentId, candle: bar(at) })));
    await batch(end);
    await setCollectionTargets(db, ids, true);
    for (let i = 0; i < 14; i++) {
      const worker = new AggregationWorker(pool, { ...DEFAULT_AGGREGATION_LIMITS, maxPendingJobs: 200, liveReserveJobs: 50 },
        () => now, e => errors.push(e), { liveOnly: i > 0 && i < 12, catchupOnly: i >= 12, catchupLane: { capacity, index: i - 12 } }, memory);
      workers.push(worker);
      worker.start();
    }
    await wait(async () => Number((await sql<{ n: string }>`SELECT count(*) n FROM aggregation_jobs WHERE kind='live'
      AND cursor_unix=${now} AND status='queued' AND checkpoint->'live'->>'phase'='fresh'`.execute(db)).rows[0]!.n) === 848);
    const received = new Map<number, number>(), ack = new Map<number, number>();
    let firstWrite = Infinity;
    if (process.env.AGGREGATION_FRESH_MICROBATCH === "1") {
      const insert = candles.insertCandleBatch;
      vi.spyOn(candles, "insertCandleBatch").mockImplementation(async (connection, rows, timeout) => {
        firstWrite = Math.min(firstWrite, performance.now());
        const result = await insert(connection, rows, timeout);
        const committed = performance.now();
        for (const row of rows) ack.set(row.instrumentId, committed);
        return result;
      });
      // Only the seeded minute is eligible for REST repair during target discovery.
      const clock = new RealClock();
      const discoveryTime = vi.spyOn(clock, "nowMs").mockReturnValue(now * 1000 + DEFAULT_FRESH_OPTIONS.fallbackDelayMs);
      collector = new FreshCollector(db, {} as BybitClient, clock, { ...DEFAULT_FRESH_OPTIONS, repairMinutes: 1 },
        (event, detail) => { if (event.endsWith("_failed")) errors.push({ event, detail }); },
        { setSymbols: () => undefined, stop: () => undefined }, undefined, count => {
          for (const worker of workers) if (worker.wakeFresh() && --count === 0) break;
        });
      await collector.pollOnce();
      discoveryTime.mockRestore();
    }
    const start = performance.now();
    if (collector) {
      const minute = bar(now);
      now += 60;
      for (const { id, symbol } of instruments) {
        received.set(id, performance.now());
        if (!collector.enqueue(symbol, minute)) throw new Error("Fresh buffer overflow");
      }
    } else {
      expect((await batch(now)).inserted).toBe(848);
      now += 60;
      const committed = performance.now();
      for (const id of ids) { received.set(id, start); ack.set(id, committed); }
      for (const worker of workers) worker.wakeFresh();
    }
    // A worker that started before the insert committed can finish without consuming it.
    const seen = new Map<number, number>();
    await wait(async () => {
      const rows = await db.selectFrom("aggregated_candles").select("instrument_id").where("timeframe", "=", "2m")
        .where("open_time_unix", "=", String(end)).where("real_minutes", "=", 2).execute();
      const ms = performance.now() - start;
      for (const row of rows) if (!seen.has(row.instrument_id)) seen.set(row.instrument_id, ms);
      return rows.length === 848;
    });
    const times = ids.map(id => seen.get(id)!).sort((a, b) => a - b);
    if (collector) {
      await collector.idle();
      expect(collector.diagnostics()).toMatchObject({ inserted: 848, batches: 14, failed: 0, retries: 0, pending: 0 });
    }
    expect(ack.size).toBe(848);
    expect(times.every(Number.isFinite)).toBe(true);
    const p95From = (origin: Map<number, number>) => ids.map(id => seen.get(id)! - (origin.get(id)! - start)).sort((a,b) => a-b)[805];
    const insertMs = Math.max(...ack.values()) - start;
    console.info({ firstWriteMs: collector ? firstWrite - start : 0, firstAckMs: Math.min(...ack.values()) - start, insertMs,
      firstPublishedMs: times[0], publishedBeforeLastAck: times.filter(t => t < insertMs).length,
      p50: times[423], p95: times[805], p95FromReceipt: p95From(received), p95AfterAck: p95From(ack), max: times.at(-1), within5s: times.filter(t => t <= 5000).length });
    const pending = async () => Number((await sql<{n:string}>`SELECT count(*) n FROM aggregation_dirty`.execute(db)).rows[0]!.n);
    const left = await pending();
    await wait(async () => await pending() === 0);
    console.info({left, drainedMs: performance.now()-start});
    expect(errors).toEqual([]);
  } finally {
    await collector?.stop();
    vi.restoreAllMocks();
    await Promise.all(workers.map(worker => worker.stop()));
    await pool.destroy();
    await db.destroy();
    try { await sql`DROP SCHEMA IF EXISTS ${sql.id(name)} CASCADE`.execute(root); }
    finally { await root.destroy(); }
  }
}, 400000);
