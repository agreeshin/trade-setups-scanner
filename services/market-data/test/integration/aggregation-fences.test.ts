import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { sql, type Kysely } from "kysely";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { bucketBounds, type Timeframe } from "../../src/aggregation/model.js";
import { AggregationWorker } from "../../src/aggregation/runtime.js";
import { cancelAggregationJob, createAggregationJob, DEFAULT_AGGREGATION_LIMITS } from "../../src/aggregation/storage.js";
import { setCollectionTarget } from "../../src/ingest/continuous.js";
import { insertCandles, type CandleInsert } from "../../src/storage/candles.js";
import { ensureInstrument } from "../../src/storage/instruments.js";
import { ensureMonthPartitions } from "../../src/storage/partitions.js";

// Deliberately do not fall back to TEST_DATABASE_URL: the other integration
// suites own/clean their shared database and may execute in another session.
const DATABASE_URL = process.env.AGGREGATION_FENCES_TEST_DATABASE_URL;
const BASE = Date.parse("2024-03-13T00:00:00Z") / 1000;
const MINUTE = 60;
const SOURCE_LOCK_NAMESPACE = 716243922;
const LIMITS = { ...DEFAULT_AGGREGATION_LIMITS, rawReserveBytes: 0, maxDatabaseBytes: Number.MAX_SAFE_INTEGER };

function candle(at = BASE, value = "1"): CandleInsert {
  return { openTime: new Date(at * 1000), open: value, high: value, low: value, close: value, volume: value, quoteTurnover: value };
}

function deferred() {
  let release = () => undefined as void;
  return { promise: new Promise<void>((resolve) => { release = resolve; }), resolve: () => release() };
}

describe.skipIf(!DATABASE_URL)("isolated PostgreSQL aggregation dirty/fence invariants", () => {
  let db: Kysely<MarketDataDB>;
  let instrumentId: number;

  beforeAll(async () => {
    if (new URL(DATABASE_URL!).pathname !== "/market_aggregate_fences_test") {
      throw new Error("Aggregation fence tests require their dedicated market_aggregate_fences_test database");
    }
    db = createDb(DATABASE_URL!, { max: 5, statementTimeoutMs: 5000, applicationName: "aggregation-fences-test" });
    const server = await sql<{ version: string }>`SELECT current_setting('server_version_num') version`.execute(db);
    expect(Number(server.rows[0]!.version)).toBeGreaterThanOrEqual(170000);
    expect(Number(server.rows[0]!.version)).toBeLessThan(180000);
    const migration = await createMigrator(db).migrateToLatest();
    if (migration.error) throw new Error("Aggregation fence migration failed", { cause: migration.error });
  });

  beforeEach(async () => {
    instrumentId = await ensureInstrument(db, {
      exchangeCode: "bybit", category: "linear", symbol: `FENCE${randomUUID().replaceAll("-", "").toUpperCase()}USDT`,
    });
  });

  afterEach(async () => {
    if (!db || instrumentId === undefined) return;
    // Never truncate shared tables or drop schemas/partitions. All deletions
    // concern only the instrument allocated by this individual test.
    for (const table of ["aggregation_jobs", "aggregation_heads", "aggregated_candles", "aggregation_dirty", "aggregation_targets", "collection_targets",
      "gap_verifications", "candle_conflicts", "candles"] as const) {
      await db.deleteFrom(table).where("instrument_id", "=", instrumentId).execute();
    }
    await db.deleteFrom("instruments").where("id", "=", instrumentId).execute();
  });

  afterAll(async () => { await db?.destroy(); });

  it("survives an idle transaction disconnect and replaces the aggregation connection", async () => {
    // An unhandled pg client error kills Node independently of the transaction promise.
    await promisify(execFile)(process.execPath, ["--import", "tsx", "--input-type=module", "-e", `
      import assert from 'node:assert/strict';
      import { setTimeout as delay } from 'node:timers/promises';
      import { sql } from 'kysely';
      import { createDb } from '../../src/db/db.ts';
      const codes = [];
      const db = createDb(process.env.AGGREGATION_FENCES_TEST_DATABASE_URL, {
        max: 1, statementTimeoutMs: 5000, prepareAggregationWrites: true,
        onConnectionError: error => codes.push(error.code),
      });
      const pid = async c => (await sql.raw('select pg_backend_pid() pid').execute(c)).rows[0].pid;
      try {
        const original = await pid(db);
        await assert.rejects(db.transaction().execute(async tx => {
          await tx.insertInto('aggregation_targets').values({ instrument_id: ${instrumentId}, timeframe: '2m', enabled: false }).execute();
          await sql.raw('set local idle_in_transaction_session_timeout=150').execute(tx);
          await delay(500);
          await pid(tx);
        }));
        // pg can also report socket termination without a SQLSTATE.
        assert.deepEqual(codes.filter(code => code !== undefined), ['25P03']);
        assert.notEqual(await pid(db), original);
        assert.deepEqual(await db.selectFrom('aggregation_targets').selectAll().where('instrument_id', '=', ${instrumentId}).execute(), []);
      } finally { await db.destroy(); }
    `], { cwd: new URL(".", import.meta.url), timeout: 10000 });
  }, 15000);

  async function track() {
    await db.insertInto("aggregation_targets").values({ instrument_id: instrumentId, timeframe: "2m", enabled: false }).execute();
  }

  async function dirty() {
    const result = await sql<{ generation: string; spans: string; count: string; bytes: number }>`SELECT generation::text,
      spans::text, (SELECT count(*)::text FROM unnest(spans)) count, octet_length(spans::text) bytes
      FROM aggregation_dirty WHERE instrument_id=${instrumentId}`.execute(db);
    return result.rows[0];
  }

  async function dirtyRanges() {
    const result = await sql<{ lo: string; hi: string }>`SELECT lower(r)::text lo,upper(r)::text hi
      FROM aggregation_dirty d CROSS JOIN LATERAL unnest(d.spans) r
      WHERE d.instrument_id=${instrumentId} ORDER BY lower(r)`.execute(db);
    return result.rows.map((row) => [Number(row.lo), Number(row.hi)]);
  }

  async function rawRevision() {
    return (await db.selectFrom("candle_insert_heads").select("revision")
      .where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow()).revision;
  }

  async function generation(jobId: string) {
    return (await db.selectFrom("aggregation_fences").select("generation").where("job_id", "=", jobId).executeTakeFirstOrThrow()).generation;
  }

  async function fence(from = BASE, to = BASE + 600, timeframe: Timeframe = "2m") {
    const job = await createAggregationJob(db, {
      instrumentId, fromUnix: from, toUnix: to, timeframes: [timeframe], idempotencyKey: randomUUID(),
    }, LIMITS);
    // Match the worker's source registration lock order, not a bare fence insert
    // that could itself introduce a source-transaction registration race.
    const row = await db.transaction().execute(async (tx) => {
      await sql`SELECT pg_advisory_xact_lock(${SOURCE_LOCK_NAMESPACE},${instrumentId})`.execute(tx);
      await tx.selectFrom("aggregation_jobs").select("id").where("id", "=", job.id).forUpdate().executeTakeFirstOrThrow();
      return tx.insertInto("aggregation_fences").values({
        job_id: job.id, instrument_id: instrumentId, from_unix: String(from), to_unix: String(to),
      }).returningAll().executeTakeFirstOrThrow();
    });
    return row;
  }

  it("tracks only actual canonical inserts, not identical or conflict-only observations", async () => {
    const guard = await fence();
    expect(await dirty()).toBeUndefined();
    expect(await rawRevision()).toBe("0");
    expect(await insertCandles(db, instrumentId, [candle()])).toEqual({ inserted: 1, conflicting: 0 });
    expect(await rawRevision()).toBe("1");
    expect(await dirtyRanges()).toEqual([[BASE, BASE + MINUTE]]);
    expect(BigInt(await generation(guard.job_id))).toBeGreaterThan(BigInt(guard.generation));
    const savedDirty = await dirty();
    const savedGeneration = await generation(guard.job_id);
    const journal = await db.selectFrom("candle_insert_journal").selectAll().where("instrument_id", "=", instrumentId).execute();

    expect(await insertCandles(db, instrumentId, [candle(BASE, "1.000")])).toEqual({ inserted: 0, conflicting: 0 });
    expect(await insertCandles(db, instrumentId, [candle(BASE, "2")])).toEqual({ inserted: 0, conflicting: 1 });
    expect(await dirty()).toEqual(savedDirty);
    expect(await generation(guard.job_id)).toBe(savedGeneration);
    expect(await rawRevision()).toBe("1");
    expect(await db.selectFrom("candle_insert_journal").selectAll().where("instrument_id", "=", instrumentId).execute()).toEqual(journal);
    expect(await db.selectFrom("candle_conflicts").selectAll().where("instrument_id", "=", instrumentId).execute()).toHaveLength(1);

    // An existing key cannot enlarge the dirty envelope of a mixed write.
    expect(await insertCandles(db, instrumentId, [candle(BASE, "2"), candle(BASE + 120)])).toEqual({ inserted: 1, conflicting: 1 });
    expect(await dirtyRanges()).toEqual([[BASE, BASE + 60], [BASE + 120, BASE + 180]]);
    expect(await rawRevision()).toBe("2");
  });

  it("rolls raw, dirty and fence mutations back atomically with the canonical transaction", async () => {
    const guard = await fence();
    let rolledBackGeneration: string | undefined;
    await expect(db.transaction().execute(async (tx) => {
      await insertCandles(tx, instrumentId, [candle()]);
      const row = await tx.selectFrom("aggregation_dirty").select("generation").where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow();
      rolledBackGeneration = row.generation;
      throw new Error("intentional source rollback");
    })).rejects.toThrow("intentional source rollback");
    expect(await dirty()).toBeUndefined();
    expect(await rawRevision()).toBe("0");
    expect(await generation(guard.job_id)).toBe(guard.generation);
    expect(await db.selectFrom("candles").select("open_time").where("instrument_id", "=", instrumentId).execute()).toHaveLength(0);
    await insertCandles(db, instrumentId, [candle()]);
    expect(BigInt((await dirty())!.generation)).toBeGreaterThan(BigInt(rolledBackGeneration!));
  });

  it("marks marker insert/update/delete dependencies with explicit inclusive-to-exclusive conversion, without raw revisions", async () => {
    const guard = await fence();
    await insertCandles(db, instrumentId, [candle()]);
    await db.deleteFrom("aggregation_dirty").where("instrument_id", "=", instrumentId).execute();
    const raw = await rawRevision();
    let previousGeneration = await generation(guard.job_id);
    const marker = await db.insertInto("gap_verifications").values({
      instrument_id: instrumentId, from_ts: new Date((BASE + 120) * 1000), to_ts: new Date((BASE + 180) * 1000), kind: "no_trade", source: "repair",
    }).returning("id").executeTakeFirstOrThrow();
    expect(await dirtyRanges()).toEqual([[BASE + 120, BASE + 240]]);
    expect(BigInt(await generation(guard.job_id))).toBeGreaterThan(BigInt(previousGeneration));
    expect(await rawRevision()).toBe(raw);

    previousGeneration = await generation(guard.job_id);
    await db.deleteFrom("aggregation_dirty").where("instrument_id", "=", instrumentId).execute();
    await db.updateTable("gap_verifications").set({ from_ts: new Date((BASE + 300) * 1000), to_ts: new Date((BASE + 300) * 1000) })
      .where("id", "=", marker.id).execute();
    expect(await dirtyRanges()).toEqual([[BASE + 120, BASE + 240], [BASE + 300, BASE + 360]]);
    expect(BigInt(await generation(guard.job_id))).toBeGreaterThan(BigInt(previousGeneration));
    expect(await rawRevision()).toBe(raw);

    previousGeneration = await generation(guard.job_id);
    await db.deleteFrom("aggregation_dirty").where("instrument_id", "=", instrumentId).execute();
    await db.deleteFrom("gap_verifications").where("id", "=", marker.id).execute();
    expect(await dirtyRanges()).toEqual([[BASE + 300, BASE + 360]]);
    expect(BigInt(await generation(guard.job_id))).toBeGreaterThan(BigInt(previousGeneration));
    expect(await rawRevision()).toBe(raw);
    expect(await db.selectFrom("candle_insert_journal").selectAll().where("instrument_id", "=", instrumentId).execute()).toHaveLength(1);
  });

  it.each(["listed_at", "delisted_at", "status"] as const)("invalidates lifecycle %s quality without revising canonical candles", async (field) => {
    const guard = await fence();
    await db.updateTable("instruments").set({ category: "linear" }).where("id", "=", instrumentId).execute();
    expect(await dirty()).toBeUndefined();
    expect(await generation(guard.job_id)).toBe(guard.generation);
    const change = field === "status" ? { status: "delisted" as const }
      : field === "listed_at" ? { listed_at: new Date(BASE * 1000) } : { delisted_at: new Date(BASE * 1000) };
    await db.updateTable("instruments").set(change).where("id", "=", instrumentId).execute();
    expect(await dirtyRanges()).toEqual([[0, 4102444800]]);
    expect(BigInt(await generation(guard.job_id))).toBeGreaterThan(BigInt(guard.generation));
    expect(await rawRevision()).toBe("0");
  });

  it("updates only overlapping half-open fences, not unrelated fresh intervals", async () => {
    const historical = await fence(BASE, BASE + 600);
    const fresh = await fence(BASE + 600, BASE + 1200);
    await insertCandles(db, instrumentId, [candle(BASE - MINUTE)]);
    expect(await generation(historical.job_id)).toBe(historical.generation);
    expect(await generation(fresh.job_id)).toBe(fresh.generation);
    await insertCandles(db, instrumentId, [candle(BASE + 600)]);
    expect(await generation(historical.job_id)).toBe(historical.generation);
    const freshAfter = await generation(fresh.job_id);
    expect(BigInt(freshAfter)).toBeGreaterThan(BigInt(fresh.generation));
    await insertCandles(db, instrumentId, [candle(BASE + 540)]);
    expect(BigInt(await generation(historical.job_id))).toBeGreaterThan(BigInt(historical.generation));
    expect(await generation(fresh.job_id)).toBe(freshAfter);
  });

  it("protects the whole week/month dependency when an earlier day changes, without invalidating an unrelated day", async () => {
    const week = bucketBounds("1w", BASE);
    const month = bucketBounds("1M", BASE);
    const weekly = await fence(week.openTimeUnix, week.endTimeUnix, "1w");
    const monthly = await fence(month.openTimeUnix, month.endTimeUnix, "1M");
    const today = await fence(BASE, BASE + 86400, "1d");
    const otherMonth = await fence(month.endTimeUnix, month.endTimeUnix + 86400, "1d");
    await insertCandles(db, instrumentId, [candle(week.openTimeUnix + MINUTE)]);
    expect(BigInt(await generation(weekly.job_id))).toBeGreaterThan(BigInt(weekly.generation));
    expect(BigInt(await generation(monthly.job_id))).toBeGreaterThan(BigInt(monthly.generation));
    expect(await generation(today.job_id)).toBe(today.generation);
    expect(await generation(otherMonth.job_id)).toBe(otherMonth.generation);
  });

  it("coalesces the 65th disjoint dirty span losslessly into a finite envelope", async () => {
    await track();
    const starts = Array.from({ length: 65 }, (_, index) => BASE + index * 120);
    for (const at of starts.slice(0, 64)) await insertCandles(db, instrumentId, [candle(at)]);
    expect((await dirty())!.count).toBe("64");
    expect(await dirtyRanges()).toEqual(starts.slice(0, 64).map((at) => [at, at + MINUTE]));
    const previousGeneration = (await dirty())!.generation;
    await insertCandles(db, instrumentId, [candle(starts[64])]);
    const compacted = (await dirty())!;
    expect(compacted.count).toBe("1");
    expect(compacted.bytes).toBeLessThanOrEqual(16384);
    expect(BigInt(compacted.generation)).toBeGreaterThan(BigInt(previousGeneration));
    expect(await dirtyRanges()).toEqual([[BASE, starts[64]! + MINUTE]]);
    const containment = await sql<{ all_present: boolean }>`SELECT bool_and(int8range(at,at+60,'[)') <@ d.spans) all_present
      FROM aggregation_dirty d CROSS JOIN unnest(${starts}::bigint[]) at WHERE d.instrument_id=${instrumentId}`.execute(db);
    expect(containment.rows[0]!.all_present).toBe(true);
    expect(await rawRevision()).toBe("65");
    expect(await db.selectFrom("candles").select("open_time").where("instrument_id", "=", instrumentId).execute()).toHaveLength(65);
  }, 15_000);

  it("never reuses a dirty or fence generation after removal/recreation (no ABA)", async () => {
    const guard = await fence();
    await insertCandles(db, instrumentId, [candle()]);
    const firstDirty = (await dirty())!.generation;
    const firstFence = await generation(guard.job_id);
    await db.deleteFrom("aggregation_dirty").where("instrument_id", "=", instrumentId).execute();
    await insertCandles(db, instrumentId, [candle(BASE + 120)]);
    const secondDirty = (await dirty())!.generation;
    const secondFence = await generation(guard.job_id);
    expect(BigInt(secondDirty)).toBeGreaterThan(BigInt(firstDirty));
    expect(BigInt(secondFence)).toBeGreaterThan(BigInt(firstFence));
    const recreated = await db.transaction().execute(async (tx) => {
      await sql`SELECT pg_advisory_xact_lock(${SOURCE_LOCK_NAMESPACE},${instrumentId})`.execute(tx);
      await tx.selectFrom("aggregation_jobs").select("id").where("id", "=", guard.job_id).forUpdate().executeTakeFirstOrThrow();
      await tx.deleteFrom("aggregation_fences").where("job_id", "=", guard.job_id).execute();
      return tx.insertInto("aggregation_fences").values({ job_id: guard.job_id, instrument_id: instrumentId,
        from_unix: guard.from_unix, to_unix: guard.to_unix }).returning("generation").executeTakeFirstOrThrow();
    });
    expect(BigInt(recreated.generation)).toBeGreaterThan(BigInt(secondFence));
    expect(BigInt(recreated.generation)).toBeGreaterThan(BigInt(secondDirty));
    await insertCandles(db, instrumentId, [candle(BASE + 240)]);
    expect(BigInt(await generation(guard.job_id))).toBeGreaterThan(BigInt(recreated.generation));
    expect(BigInt((await dirty())!.generation)).toBeGreaterThan(BigInt(secondDirty));
  });

  it("does not discard a later materialized bucket's dirty span when the earliest span has no materialization", async () => {
    const later = BASE + 600;
    // Seed before tracking so the completed baseline leaves no unrelated dirty
    // work. Only the later 2m bucket is materialized; BASE remains unmaterialized.
    await insertCandles(db, instrumentId, [candle(later)]);
    const job = await createAggregationJob(db, {
      instrumentId, fromUnix: later, toUnix: later + 120, timeframes: ["2m"], idempotencyKey: randomUUID(),
    }, LIMITS);
    const errors: unknown[] = [];
    const worker = new AggregationWorker(db, LIMITS, () => later + 120, (error) => { errors.push(error); });
    try {
      expect(await worker.pollOnce(1)).toBe(1);
      expect((await db.selectFrom("aggregation_jobs").select("status").where("id", "=", job.id).executeTakeFirstOrThrow()).status).toBe("done");
      const baseline = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId)
        .where("open_time_unix", "=", String(later)).executeTakeFirstOrThrow();
      expect(baseline).toMatchObject({ real_minutes: 1, expected_minutes: 2, volume: "1" });
      expect(await dirty()).toBeUndefined();

      // Two distinct committed mutations: inspecting the irrelevant earlier
      // span must never ACK/delete the later span that repairs this saved row.
      await insertCandles(db, instrumentId, [candle(BASE)]);
      await insertCandles(db, instrumentId, [candle(later + MINUTE)]);
      expect(await dirtyRanges()).toEqual([[BASE, BASE + MINUTE], [later + MINUTE, later + 120]]);
      expect(BigInt((await dirty())!.generation)).toBeGreaterThan(BigInt(baseline.revision));
      for (let pass = 0; pass < 3; pass += 1) await worker.pollOnce(4);

      const saved = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId)
        .where("open_time_unix", "=", String(later)).executeTakeFirstOrThrow();
      const pending = await sql<{ retained: boolean }>`SELECT EXISTS(SELECT 1 FROM aggregation_dirty
        WHERE instrument_id=${instrumentId} AND int8range(${later + MINUTE}::bigint,${later + 120}::bigint,'[)') <@ spans) retained`.execute(db);
      const corrected = saved.real_minutes === 2 && saved.expected_minutes === 2 && saved.volume === "2";
      // Publication is allowed to finish or remain durably pending. A stale
      // aggregate PLUS no retained repair span is the data-loss regression.
      expect({ corrected, durablyPending: pending.rows[0]!.retained }).not.toEqual({ corrected: false, durablyPending: false });
      expect(errors).toEqual([]);
      expect(await rawRevision()).toBe("3");
    } finally {
      await worker.stop();
    }
  });

  it.each([9, 10])("bounds a ten-minute read with page size %i", async (pageSize) => {
    await insertCandles(db, instrumentId, Array.from({ length: 10 }, (_, i) => candle(BASE + i * MINUTE)));
    const limits = { ...LIMITS, pageSize };
    const errors: unknown[] = [];
    const worker = new AggregationWorker(db, limits, () => BASE + 600, e => errors.push(e));
    try {
      const job = await createAggregationJob(db, { instrumentId, fromUnix: BASE, toUnix: BASE + 600,
        timeframes: ["10m"], idempotencyKey: randomUUID() }, limits);
      await worker.pollOnce(1);
      expect(await db.selectFrom("aggregation_jobs").select(["cursor_unix", "status"]).where("id", "=", job.id).executeTakeFirstOrThrow())
        .toEqual({ cursor_unix: String(BASE + pageSize * MINUTE), status: pageSize === 10 ? "done" : "queued" });
      if (pageSize === 9) await worker.pollOnce(1);
      expect(await db.selectFrom("aggregated_candles").select(["real_minutes", "volume"]).where("instrument_id", "=", instrumentId)
        .where("timeframe", "=", "10m").executeTakeFirstOrThrow()).toEqual({ real_minutes: 10, volume: "10" });
      expect(errors).toEqual([]);
    } finally { await worker.stop(); }
  });

  it("auditor regression: preserves a complete 10m result when a paged replacement job is cancelled after one page", async () => {
    await insertCandles(db, instrumentId, Array.from({ length: 10 }, (_, index) => candle(BASE + index * MINUTE)));
    const limits = { ...LIMITS, pageSize: 3 };
    const errors: unknown[] = [];
    const worker = new AggregationWorker(db, limits, () => BASE + 600, (error) => { errors.push(error); });
    const input = { instrumentId, fromUnix: BASE, toUnix: BASE + 600, timeframes: ["10m"] as Timeframe[] };
    try {
      const first = await createAggregationJob(db, { ...input, idempotencyKey: randomUUID() }, limits);
      await worker.pollOnce(100);
      expect((await db.selectFrom("aggregation_jobs").select("status").where("id", "=", first.id).executeTakeFirstOrThrow()).status).toBe("done");
      const baseline = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId)
        .where("timeframe", "=", "10m").where("open_time_unix", "=", String(BASE)).executeTakeFirstOrThrow();
      expect(baseline).toMatchObject({ real_minutes: 10, expected_minutes: 10, volume: "10" });

      const second = await createAggregationJob(db, { ...input, idempotencyKey: randomUUID() }, limits);
      expect(second.id).not.toBe(first.id);
      expect(await worker.pollOnce(1)).toBe(1);
      const partial = await db.selectFrom("aggregation_jobs").select(["status", "cursor_unix"]).where("id", "=", second.id).executeTakeFirstOrThrow();
      expect(partial).toEqual({ status: "queued", cursor_unix: String(BASE + 180) });
      expect((await cancelAggregationJob(db, second.id)).status).toBe("cancelled");
      const saved = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId)
        .where("timeframe", "=", "10m").where("open_time_unix", "=", String(BASE)).executeTakeFirstOrThrow();
      expect({ realMinutes: saved.real_minutes, expectedMinutes: saved.expected_minutes, volume: saved.volume })
        .toEqual({ realMinutes: 10, expectedMinutes: 10, volume: "10" });
      expect(errors).toEqual([]);
    } finally {
      await worker.stop();
    }
  });

  it("auditor regression: materializes a newly filled middle bucket instead of silently acknowledging its dirty work", async () => {
    await insertCandles(db, instrumentId, [candle(BASE), candle(BASE + 9 * MINUTE)]);
    const errors: unknown[] = [];
    const worker = new AggregationWorker(db, LIMITS, () => BASE + 600, (error) => { errors.push(error); });
    try {
      const job = await createAggregationJob(db, {
        instrumentId, fromUnix: BASE, toUnix: BASE + 600, timeframes: ["2m"], idempotencyKey: randomUUID(),
      }, LIMITS);
      await worker.pollOnce(20);
      expect((await db.selectFrom("aggregation_jobs").select("status").where("id", "=", job.id).executeTakeFirstOrThrow()).status).toBe("done");
      await insertCandles(db, instrumentId, [candle(BASE + 4 * MINUTE), candle(BASE + 5 * MINUTE)]);
      expect(await dirtyRanges()).toEqual([[BASE + 240, BASE + 360]]);

      // This fixture needs only one tiny repair. Allow up to 100 page turns,
      // then require real progress rather than accepting durable-but-stuck work.
      for (let pass = 0; pass < 5; pass += 1) await worker.pollOnce(20);
      const saved = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId)
        .where("timeframe", "=", "2m").where("open_time_unix", "=", String(BASE + 240)).executeTakeFirst();
      expect({ realMinutes: saved?.real_minutes ?? 0, expectedMinutes: saved?.expected_minutes ?? null,
        volume: saved?.volume ?? null, pendingRanges: await dirtyRanges() })
        .toMatchObject({ realMinutes: 2, expectedMinutes: 2, volume: "2" });
      expect(errors).toEqual([]);
      expect(await rawRevision()).toBe("2");
    } finally {
      await worker.stop();
    }
  });

  it("auditor regression: re-enabling live catches up all stored buckets skipped while disabled", async () => {
    let now = BASE + MINUTE;
    await insertCandles(db, instrumentId, [candle(BASE)]);
    const errors: unknown[] = [];
    const worker = new AggregationWorker(db, { ...LIMITS, pageSize: 3 }, () => now, (error) => { errors.push(error); });
    const target = (enabled: boolean) => setCollectionTarget(db, instrumentId, enabled);
    try {
      await target(true);
      await worker.pollOnce(20);
      expect(await db.selectFrom("aggregation_heads").select(["open_time_unix", "real_minutes"]).where("instrument_id", "=", instrumentId).where("timeframe", "=", "2m").execute())
        .toEqual([{ open_time_unix: String(BASE), real_minutes: 1 }]);

      now = BASE + 3 * MINUTE;
      await insertCandles(db, instrumentId, [candle(BASE + MINUTE), candle(BASE + 2 * MINUTE)]);
      await worker.pollOnce(20);
      expect(await db.selectFrom("aggregation_heads").select(["open_time_unix", "real_minutes"]).where("instrument_id", "=", instrumentId).where("timeframe", "=", "2m").execute())
        .toEqual([{ open_time_unix: String(BASE + 120), real_minutes: 1 }]);
      await target(false);

      // Explicit saved canonical history can arrive while collection is off: close the saved head and two further
      // buckets, then provide one real closed minute for the new current head.
      await insertCandles(db, instrumentId, Array.from({ length: 6 }, (_, index) => candle(BASE + (index + 3) * MINUTE)));
      now = BASE + 9 * MINUTE;
      await target(true);
      for (let pass = 0; pass < 5; pass += 1) await worker.pollOnce(20);

      const closed = await db.selectFrom("aggregated_candles").select(["open_time_unix", "real_minutes", "expected_minutes", "volume"])
        .where("instrument_id", "=", instrumentId).where("timeframe", "=", "2m")
        .where("open_time_unix", ">=", String(BASE)).where("open_time_unix", "<", String(BASE + 480)).orderBy("open_time_unix").execute();
      expect(closed).toEqual([0, 120, 240, 360].map((offset) => ({
        open_time_unix: String(BASE + offset), real_minutes: 2, expected_minutes: 2, volume: "2",
      })));
      expect(await db.selectFrom("aggregation_heads").select(["open_time_unix", "real_minutes", "volume"])
        .where("instrument_id", "=", instrumentId).where("timeframe", "=", "2m").execute())
        .toEqual([{ open_time_unix: String(BASE + 480), real_minutes: 1, volume: "1" }]);
      expect(await db.selectFrom("candles").select("open_time").where("instrument_id", "=", instrumentId).execute()).toHaveLength(9);
      expect(errors).toEqual([]);
    } finally {
      await worker.stop();
    }
  }, 15_000);

  it("waits for a raw transaction that entered before fence registration, then includes its committed minute", async () => {
    // Avoid unrelated partition DDL locks obscuring the advisory-lock protocol.
    await ensureMonthPartitions(db, new Date(BASE * 1000), new Date(BASE * 1000));
    const inserted = deferred();
    const commit = deferred();
    let writerPid = 0;
    const writer = db.transaction().execute(async (tx) => {
      writerPid = (await sql<{ pid: number }>`SELECT pg_backend_pid() pid`.execute(tx)).rows[0]!.pid;
      // No target/job/fence exists yet. The source trigger must STILL retain
      // the registration lock until commit, even when it creates no dirty row.
      await insertCandles(tx, instrumentId, [candle(BASE + MINUTE)]);
      inserted.resolve();
      await commit.promise;
    });
    const errors: unknown[] = [];
    let worker: AggregationWorker | undefined;
    let run: Promise<number> | undefined;
    let observedFence: string | undefined;
    try {
      await Promise.race([inserted.promise, writer]);
      expect(await dirty()).toBeUndefined();
      const job = await createAggregationJob(db, {
        instrumentId, fromUnix: BASE, toUnix: BASE + 120, timeframes: ["2m"], idempotencyKey: randomUUID(),
      }, LIMITS);
      worker = new AggregationWorker(db, LIMITS, () => BASE + 120, (error) => { errors.push(error); }, {
        afterRead: async () => { observedFence = await generation(job.id); },
      });
      run = worker.pollOnce(1);
      await expect.poll(async () => {
        const waiting = await sql<{ n: string }>`SELECT count(*)::text n FROM pg_locks l
          WHERE l.locktype='advisory' AND l.classid=${SOURCE_LOCK_NAMESPACE}::oid AND l.objid=${instrumentId}::oid
            AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT l.granted
            AND ${writerPid}=ANY(pg_blocking_pids(l.pid))`.execute(db);
        return Number(waiting.rows[0]!.n);
      }, { timeout: 3000, interval: 20 }).toBeGreaterThan(0);
      expect(await db.selectFrom("aggregation_fences").select("job_id").where("job_id", "=", job.id).execute()).toHaveLength(0);
      expect((await db.selectFrom("aggregation_jobs").select("status").where("id", "=", job.id).executeTakeFirstOrThrow()).status).toBe("running");
      commit.resolve();
      await writer;
      expect(await run).toBe(1);
      expect(errors).toEqual([]);
      expect(observedFence).toBeDefined();
      expect((await db.selectFrom("aggregation_jobs").select("status").where("id", "=", job.id).executeTakeFirstOrThrow()).status).toBe("done");
      const saved = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow();
      expect(saved).toMatchObject({ real_minutes: 1, expected_minutes: 2, volume: "1", data_through_unix: null, max_minute_unix: String(BASE + MINUTE) });
      expect(await rawRevision()).toBe("1");
    } finally {
      commit.resolve();
      await Promise.allSettled(run === undefined ? [writer] : [writer, run]);
      await worker?.stop();
    }
  }, 15_000);
});
