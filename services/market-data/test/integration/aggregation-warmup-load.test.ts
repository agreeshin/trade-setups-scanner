import { randomUUID } from "node:crypto";
import { sql } from "kysely";
import { expect, it } from "vitest";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import { AggregationWorker, HistoryPageMemory } from "../../src/aggregation/runtime.js";
import { createAggregationJob, DEFAULT_AGGREGATION_LIMITS, WINDOW_WARMUP } from "../../src/aggregation/storage.js";
import { setCollectionTargets } from "../../src/ingest/continuous.js";
import { ensureInstruments } from "../../src/storage/instruments.js";
import { ensureMonthPartitions } from "../../src/storage/partitions.js";
import { ensureWatermarks } from "../../src/storage/watermarks.js";

const url = process.env.AGGREGATION_LIVE_TEST_DATABASE_URL;
it.skipIf(!url || process.env.AGGREGATION_WARMUP_LOAD !== "1")("builds 848 complete raw windows on two catch-up lanes", async () => {
  const scoped = new URL(url!);
  expect(scoped.pathname).toMatch(/_test$/);
  const root = createDb(url!);
  const end = Date.parse("2024-05-31T12:00:00Z") / 1000;
  const start = end - 192 * 3600;
  const limits = { ...DEFAULT_AGGREGATION_LIMITS, maxPendingJobs: 200, liveReserveJobs: 50 };
  const errors: unknown[] = [];
  const memory = new HistoryPageMemory();
  const workers: AggregationWorker[] = [];
  const name = `warmup_${randomUUID().replaceAll("-", "")}`;
  scoped.searchParams.set("options", `-c search_path=${name}`);
  const db = createDb(scoped.toString(), { max: 5, statementTimeoutMs: 30000 });
  try {
    await sql`CREATE SCHEMA ${sql.id(name)}`.execute(root);
    const migration = await createMigrator(db).migrateToLatest();
    if (migration.error) throw new Error("Warmup migration failed", { cause: migration.error });
    const ids = (await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" },
      Array.from({ length: 848 }, (_, i) => `LOAD${i}USDT`))).map(row => row.id);
    expect(ids).toHaveLength(848);
    await ensureMonthPartitions(db, new Date(start * 1000), new Date(end * 1000));
    const seed = performance.now();
    for (let i = 0; i < ids.length; i += 16) {
      await sql`INSERT INTO candles(instrument_id,open_time,open,high,low,close,volume,quote_turnover)
        SELECT id,to_timestamp(t),10,12,9,11,1,11 FROM unnest(${ids.slice(i, i + 16)}::int[]) id
        CROSS JOIN generate_series(${start}::bigint,${end - 60}::bigint,60) t`.execute(db);
    }
    await ensureWatermarks(db, ids);
    await setCollectionTargets(db, ids, true);
    console.info("raw seed ms", Math.round(performance.now() - seed));
    for (let i = 0; i < 2; i++) workers.push(new AggregationWorker(db, limits, () => end,
      error => errors.push(error), { catchupOnly: true }, memory));
    const begin = performance.now();
    for (let i = 0; i < ids.length; i += 48) {
      const batch = ids.slice(i, i + 48);
      for (const instrumentId of batch) {
        for (const [timeframe, seconds] of [["15m", 900], ["30m", 1800], ["1h", 3600]] as const) {
          await createAggregationJob(db, { instrumentId, timeframes: [timeframe], fromUnix: end - 192 * seconds,
            toUnix: end, idempotencyKey: `${WINDOW_WARMUP}${instrumentId}:${timeframe}` }, limits);
        }
      }
      while (true) {
        const pages = await Promise.all(workers.map(worker => worker.pollOnce()));
        expect(errors).toEqual([]);
        if (pages.every(n => n === 0)) break;
      }
      const done = await db.selectFrom("aggregation_jobs").select("id").where("instrument_id", "in", batch).where("status", "=", "done").execute();
      expect(done).toHaveLength(batch.length * 3);
      console.info("warm instruments/ms", i + batch.length, Math.round(performance.now() - begin));
    }
    const complete = await sql`SELECT instrument_id,timeframe FROM aggregated_candles
      WHERE real_minutes=expected_minutes AND real_minutes>0 GROUP BY instrument_id,timeframe
      HAVING count(*)=192 AND max(end_time_unix)=${end}`.execute(db);
    expect(complete.rows).toHaveLength(848 * 3);
  } finally {
    await Promise.all(workers.map(worker => worker.stop()));
    await db.destroy();
    try { await sql`DROP SCHEMA IF EXISTS ${sql.id(name)} CASCADE`.execute(root); }
    finally { await root.destroy(); }
  }
}, 1_800_000);
