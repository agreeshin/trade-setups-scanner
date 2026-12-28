import { randomUUID } from "node:crypto";
import { sql } from "kysely";
import { it, expect } from "vitest";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import { AggregationWorker, HistoryPageMemory, CatchupCapacity } from "../../src/aggregation/runtime.js";
import { DEFAULT_AGGREGATION_LIMITS } from "../../src/aggregation/storage.js";
import { setCollectionTargets } from "../../src/ingest/continuous.js";
import { ensureInstruments } from "../../src/storage/instruments.js";
import { ensureMonthPartitions } from "../../src/storage/partitions.js";
import { insertCandleBatch } from "../../src/storage/candles.js";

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
    const ids = (await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" },
      Array.from({ length: 848 }, (_, i) => `LOAD${i}USDT`))).map(r => r.id);
    await ensureMonthPartitions(db, new Date(end * 1000), new Date((end + 120) * 1000));
    const batch = (at: number) => insertCandleBatch(db, ids.map(instrumentId => ({ instrumentId,
      candle: { openTime: new Date(at * 1000), open: "10", high: "12", low: "9", close: "11", volume: "1", quoteTurnover: "11" } })));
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
    const start = performance.now();
    expect((await batch(now)).inserted).toBe(848);
    now += 60;
    const insertMs = performance.now() - start;
    for (const worker of workers) worker.wakeFresh();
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
    console.info({ insertMs, p50: times[423], p95: times[805], p95AfterAck: times[805]! - insertMs, max: times.at(-1), within5s: times.filter(t => t <= 5000).length });
    const pending = async () => Number((await sql<{n:string}>`SELECT count(*) n FROM aggregation_dirty`.execute(db)).rows[0]!.n);
    const left = await pending();
    await wait(async () => await pending() === 0);
    console.info({left, drainedMs: performance.now()-start});
    expect(errors).toEqual([]);
  } finally {
    await Promise.all(workers.map(worker => worker.stop()));
    await pool.destroy();
    await db.destroy();
    try { await sql`DROP SCHEMA IF EXISTS ${sql.id(name)} CASCADE`.execute(root); }
    finally { await root.destroy(); }
  }
}, 400000);
