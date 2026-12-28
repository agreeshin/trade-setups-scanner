import { randomUUID } from "node:crypto";
import { createConnection } from "node:net";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { sql, type Kysely, type Selectable } from "kysely";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { AggregationWorker, HistoryPageMemory, aggregationPageBudget } from "../../src/aggregation/runtime.js";
import { HistoryOwner } from "../../src/aggregation/history-owner.js";
import { readDenseWindow } from "../../src/aggregation/dense-window.js";
import { configuredHistoryOwner, historySocket } from "../../src/aggregation/history-socket.js";
import { TIMEFRAMES, addMinute, bucketBounds, createAccumulator, project, type AggregateProjection, type Timeframe } from "../../src/aggregation/model.js";
import { createAggregationJob, DEFAULT_AGGREGATION_LIMITS, getAggregationJob, liveProgress, readAggregateCandles } from "../../src/aggregation/storage.js";
import { setCollectionTarget } from "../../src/ingest/continuous.js";
import * as backfillPlans from "../../src/ingest/plans.js";
import { ensureInstrument } from "../../src/storage/instruments.js";
import { insertCandles, type CandleInsert } from "../../src/storage/candles.js";
import { insertNoTradeVerification } from "../../src/storage/verifications.js";

// Explicit disposable database opt-in only: never fall back to .env/TEST_DATABASE_URL.
const DATABASE_URL = process.env.AGGREGATION_GAPS_TEST_DATABASE_URL;
const BASE = Date.parse("2024-03-11T00:00:00Z") / 1000;
const at = (minute: number) => new Date((BASE + minute * 60) * 1000);
const LIMITS = { ...DEFAULT_AGGREGATION_LIMITS, pageSize: 3, rawReserveBytes: 0 };
const NULL_OHLCV = { open: null, high: null, low: null, close: null, volume: null, quote_turnover: null };

function candle(minute: number, values: Partial<Omit<CandleInsert, "openTime">> = {}): CandleInsert {
  return { openTime: at(minute), open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.15", ...values };
}

function deferred() {
  let resolve = () => undefined as void;
  return { promise: new Promise<void>((ready) => { resolve = ready; }), resolve: () => resolve() };
}

describe.skipIf(!DATABASE_URL)("persisted HTF no-trade and missing gap coverage", () => {
  const schema = `aggregation_gaps_${randomUUID().replaceAll("-", "")}`;
  let root: Kysely<MarketDataDB> | undefined;
  let db: Kysely<MarketDataDB>;
  let instrumentId: number;
  let liveId: number | undefined;
  let schemaCreated = false;
  const workers: AggregationWorker[] = [];
  const errors: unknown[] = [];

  beforeAll(async () => {
    root = createDb(DATABASE_URL!, { max: 1, statementTimeoutMs: 5000, applicationName: "aggregation-gaps-schema" });
    await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root);
    schemaCreated = true;
    const scoped = new URL(DATABASE_URL!);
    scoped.searchParams.set("options", `-c search_path=${schema}`);
    db = createDb(scoped.toString(), { max: 4, statementTimeoutMs: 5000, applicationName: "aggregation-gaps-test" });
    const migration = await createMigrator(db, schema).migrateToLatest();
    if (migration.error) throw new Error("Gap test migrations failed", { cause: migration.error });
  });

  beforeEach(async () => {
    errors.length = 0;
    instrumentId = await ensureInstrument(db, {
      exchangeCode: "bybit", category: "linear", symbol: `GAPS${randomUUID().replaceAll("-", "").toUpperCase()}USDT`,
    });
  });

  afterEach(async () => {
    try {
      await Promise.all(workers.splice(0).map((worker) => worker.stop()));
    } finally {
      vi.restoreAllMocks();
      for (const id of [instrumentId, liveId]) {
        if (!db || id === undefined) continue;
        for (const table of ["aggregation_jobs", "aggregation_heads", "aggregated_candles", "aggregation_targets", "aggregation_dirty", "collection_targets",
          "gap_verifications", "candle_conflicts", "candles"] as const) {
          await db.deleteFrom(table).where("instrument_id", "=", id).execute();
        }
        await db.deleteFrom("instruments").where("id", "=", id).execute();
      }
      liveId = undefined;
    }
  });

  afterAll(async () => {
    try {
      await db?.destroy();
    } finally {
      if (root) {
        try {
          if (schemaCreated) await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root);
        } finally {
          await root.destroy();
        }
      }
    }
  });

  function worker(hooks: ConstructorParameters<typeof AggregationWorker>[4] = {}) {
    const instance = new AggregationWorker(db, LIMITS, () => BASE + 3600, (error) => errors.push(error), hooks);
    workers.push(instance);
    return instance;
  }

  it.each([["15m",15],["30m",30],["1h",60]] as const)("matches exact minute accumulation for %s and declines gaps", async (tf, minutes) => {
    const input = Array.from({length: minutes}, (_, i) => candle(i, {
      high: String(12 + i % 4), low: String(9 - i % 3), volume: i % 2 ? "0.00000001" : "1.010",
    }));
    const read = () => readDenseWindow(db, instrumentId, tf, BASE, BASE + minutes * 60);
    await insertCandles(db, instrumentId, input.slice(1));
    expect(await read()).toBeUndefined();
    await insertCandles(db, instrumentId, [input[0]!]);
    const expected = input.reduce((acc, row, i) => addMinute(acc, {...row, openTimeUnix: BASE + i * 60}), createAccumulator(tf, BASE));
    expect(await read()).toEqual([expected]);
    await sql`INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source)
      VALUES(${instrumentId},${at(0)},${at(0)},'no_trade','repair')`.execute(db);
    expect(await read()).toBeUndefined();
  });

  it.each(["late", "lease", "marker"])("fences window publication after %s change", async mode => {
    const input = Array.from({length: 60}, (_, i) => candle(i));
    await insertCandles(db, instrumentId, mode === "late" ? input.slice(1) : input);
    await setCollectionTarget(db, instrumentId, true);
    const limits = {...LIMITS, pageSize: 60};
    await createAggregationJob(db, {instrumentId, fromUnix: BASE, toUnix: BASE + 3600,
      timeframes: ["1h"], idempotencyKey: `live-warmup:window:${instrumentId}:1h`}, limits);
    let reads = 0;
    const token = randomUUID();
    const w = new AggregationWorker(db, limits, () => BASE + 3600, e => errors.push(e), {
      catchupOnly: true, afterRead: async job => {
        if (reads++) return;
        if (mode === "lease") await sql`UPDATE aggregation_jobs SET lease_token=${token} WHERE id=${job.id}`.execute(db);
        else if (mode === "late") await insertCandles(db, instrumentId, [candle(0, {high:"19"})]);
        else await sql`INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source)
          VALUES(${instrumentId},${at(0)},${at(0)},'no_trade','repair')`.execute(db);
      },
    });
    workers.push(w);
    const state = () => db.selectFrom("aggregation_jobs").select(["cursor_unix","status","lease_token"])
      .where("instrument_id","=",instrumentId).where("kind","=","history").executeTakeFirstOrThrow();
    const saved = () => db.selectFrom("aggregated_candles").select("high").where("instrument_id","=",instrumentId).execute();
    await w.pollOnce(1);
    expect(await saved()).toEqual([]);
    const mid = await state();
    expect(Number(mid.cursor_unix)).toBe(BASE);
    if (mode === "lease") {
      expect(mid.lease_token).toBe(token);
      await sql`UPDATE aggregation_jobs SET lease_until=now()-interval '1 second' WHERE lease_token=${token}`.execute(db);
    }
    await w.pollOnce(1);
    expect(errors).toEqual([]);
    expect((await state()).status).toBe("done");
    expect(await saved()).toEqual([{high: mode === "late" ? "19" : "12"}]);
  });

  it.skipIf(!process.env.HISTORY_TEST_SOCKET || !process.env.HISTORY_TEST_LOCK)("Rust history admission publishes exactly once", async () => {
    const measured = process.env.HISTORY_TEST_MEMORY === "measured";
    const io = historySocket(process.env.HISTORY_TEST_SOCKET!, process.env.HISTORY_TEST_LOCK!);
    const afterRead = vi.fn(async () => { await io.epoch(); });
    const w = new AggregationWorker(db, LIMITS, () => BASE + 3600, error => errors.push(error),
      { afterRead }, measured ? undefined : new HistoryPageMemory(() => 800 << 20),
      measured ? configuredHistoryOwner(process.env.HISTORY_DISPATCH_DIR) : new HistoryOwner(io));
    workers.push(w);
    await insertCandles(db, instrumentId, [candle(0), candle(1)]);
    const job = await createAggregationJob(db, { instrumentId, timeframes: ["2m"],
      fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, LIMITS);
    const state = () => db.selectFrom("aggregation_jobs").select(["cursor_unix", "checkpoint", "source_generation"])
      .where("id", "=", job.id).executeTakeFirstOrThrow();
    if (!measured) {
      const before = await state();
      await w.pollOnce(1);
      expect(await state()).toEqual(before);
      expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "queued", error: "waiting_history_memory" });
      expect(afterRead).not.toHaveBeenCalled();
      expect(await stored("2m")).toHaveLength(0);
      await db.updateTable("aggregation_jobs").set({ not_before: new Date(0) }).where("id", "=", job.id).execute();
    }
    await w.pollOnce(1);
    await w.pollOnce(1);
    expect(errors).toEqual([]);
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", error: null });
    expect(afterRead).toHaveBeenCalledTimes(1);
    expect(await stored("2m")).toHaveLength(1);
  });

  it("defers refused history and never repeats a published page after release fails", async () => {
    const bytes = aggregationPageBudget(LIMITS.pageSize, 1).estimatedBytes;
    const memory = new HistoryPageMemory(() => (512 << 20) + bytes);
    const afterRead = vi.fn(() => Promise.resolve());
    const runPage = vi.fn(async (_bytes: number, work: () => Promise<void>): Promise<boolean> => {
      await work();
      throw new Error("release failed");
    }).mockResolvedValueOnce(false).mockRejectedValueOnce(new Error("offline"));
    const w = new AggregationWorker(db, LIMITS, () => BASE + 3600, error => errors.push(error),
      { afterRead }, memory, { runPage, isBusy: false });
    workers.push(w);
    const job = await createAggregationJob(db, { instrumentId, timeframes: ["2m"],
      fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, LIMITS);
    const state = () => db.selectFrom("aggregation_jobs").select(["cursor_unix", "checkpoint", "source_generation"])
      .where("id", "=", job.id).executeTakeFirstOrThrow();
    const before = await state();
    for (let attempt = 0; attempt < 2; attempt++) {
      await w.pollOnce(1);
      expect(await state()).toEqual(before);
      expect(afterRead).not.toHaveBeenCalled();
      expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "queued", error: "waiting_history_memory" });
      await db.updateTable("aggregation_jobs").set({ not_before: new Date(0) }).where("id", "=", job.id).execute();
    }
    await w.pollOnce(1);
    await w.pollOnce(1);
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", error: null });
    expect(await stored("2m")).toHaveLength(1);
    expect(afterRead).toHaveBeenCalledTimes(1);
    expect(runPage).toHaveBeenCalledTimes(3);
    expect(runPage).toHaveBeenCalledWith(bytes, expect.any(Function));
    expect(errors).toEqual([new Error("offline"), new Error("release failed")]);
    const release = memory.tryReserve(bytes);
    expect(release).toBeDefined();
    release?.();
  });

  it("defers history without reading or advancing and releases memory after publication or failure", async () => {
    const bytes = aggregationPageBudget(LIMITS.pageSize, 1).estimatedBytes;
    let free = (512 << 20) + bytes - 1;
    const memory = new HistoryPageMemory(() => free);
    let reads = 0;
    const w = new AggregationWorker(db, LIMITS, () => BASE + 3600, error => errors.push(error), {
      afterRead: () => {
        expect(memory.tryReserve(bytes)).toBeUndefined();
        if (++reads === 2) return Promise.reject(new Error("fixture page failure"));
        return Promise.resolve();
      },
    }, memory);
    workers.push(w);
    const create = (minute: number) => createAggregationJob(db, { instrumentId, timeframes: ["2m"],
      fromUnix: BASE + minute * 60, toUnix: BASE + (minute + 2) * 60, idempotencyKey: randomUUID() }, LIMITS);
    const job = await create(0);
    const state = () => db.selectFrom("aggregation_jobs").select(["cursor_unix", "checkpoint", "source_generation"])
      .where("id", "=", job.id).executeTakeFirstOrThrow();
    const before = await state();
    await w.pollOnce(1);
    expect(await state()).toEqual(before);
    expect(reads).toBe(0);
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "queued", error: "waiting_history_memory" });
    free++;
    await db.updateTable("aggregation_jobs").set({ not_before: new Date(0) }).where("id", "=", job.id).execute();
    await w.pollOnce(1);
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", error: null });
    expect(await stored("2m")).toHaveLength(1);
    const second = await create(2);
    await w.pollOnce(1);
    expect(await getAggregationJob(db, second.id)).toMatchObject({ status: "failed", error: "fixture page failure" });
    expect(errors).toHaveLength(1);
    const release = memory.tryReserve(bytes);
    expect(release).toBeDefined();
    release?.();
  });

  function mark(from: number, to: number) {
    return insertNoTradeVerification(db, { instrumentId, fromTs: at(from), toTs: at(to), source: "repair" });
  }

  async function history(timeframes: Timeframe[], from = 0, to = 5, w = worker()) {
    const job = await createAggregationJob(db, {
      instrumentId, timeframes, fromUnix: BASE + from * 60, toUnix: BASE + to * 60, idempotencyKey: randomUUID(),
    }, LIMITS);
    for (let page = 0; page < 100; page += 1) {
      const saved = await getAggregationJob(db, job.id);
      if (saved.status === "done" || saved.status === "failed") break;
      await w.pollOnce(1);
    }
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", error: null });
    expect(errors).toEqual([]);
    return job;
  }

  function read(timeframe: Timeframe, to = 30, coverage = false) {
    return readAggregateCandles(db, {
      instrumentId, timeframe, fromUnix: BASE, toUnix: BASE + to * 60,
      ...(coverage ? { includePartial: true, includeEmptyCoverage: true } : {}),
    });
  }

  function stored(timeframe: Timeframe) {
    return db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", instrumentId)
      .where("timeframe", "=", timeframe).orderBy("open_time_unix").execute();
  }

  // Exercise the actual quality SQL with a full projection page independently
  // of the raw scanner's deliberately tiny pageSize in this fixture.
  async function quality(projections: AggregateProjection[], through: number, markedByBucket = new Map<string, number>()) {
    const created = await createAggregationJob(db, {
      instrumentId, timeframes: ["2m", "5m"], fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID(),
    }, LIMITS);
    const job = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", created.id).executeTakeFirstOrThrow();
    const w = worker() as unknown as {
      projections(job: Selectable<MarketDataDB["aggregation_jobs"]>, rows: AggregateProjection[], generation: string, through: number, marked: Map<string, number>):
        Promise<Omit<Selectable<MarketDataDB["aggregated_candles"]>, "computed_at" | "revision">[]>;
    };
    return w.projections(job, projections, "quality-regression", through, markedByBucket);
  }

  it("clips one shared marker union per key, retaining inclusive ends, real overrides and zero-width heads", async () => {
    await mark(-10, -3); // Ends exactly before the first bucket.
    await mark(-1, -1);
    await mark(0, 1);
    await mark(1, 2); // Overlaps the previous marker and crosses a 2m boundary.
    await mark(4, 4); // Inclusive last minute before the cutoff.
    await mark(5, 6); // Starts exactly at the cutoff: not yet evaluated.
    await mark(20, 20);
    await db.insertInto("gap_verifications").values({ instrument_id: instrumentId, from_ts: at(3), to_ts: at(3),
      kind: "other", source: "repair" }).execute();
    await db.updateTable("instruments").set({ listed_at: at(1), delisted_at: at(4) }).where("id", "=", instrumentId).execute();
    const through = BASE + 300;
    const real = addMinute(createAccumulator("2m", BASE), {
      openTimeUnix: BASE + 60, open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.15",
    });
    const projections = [
      project(createAccumulator("2m", BASE - 120), through), project(real, through),
      project(createAccumulator("2m", BASE + 120), through), project(createAccumulator("2m", BASE + 240), through),
      project(createAccumulator("5m", BASE), through), project(createAccumulator("5m", BASE + 300), through),
      project(createAccumulator("2m", BASE + 600), through),
    ];
    const rows = await quality(projections, through, new Map([[`2m:${BASE}`, 1]]));
    expect(rows.map((row) => row.quality)).toMatchObject([
      { noTradeMinutes: 1, missingMinutes: 1, evaluatedThroughUnix: BASE, lifecyclePartial: true },
      { noTradeMinutes: 1, missingMinutes: 0, evaluatedThroughUnix: BASE + 120, lifecyclePartial: true },
      { noTradeMinutes: 1, missingMinutes: 1, evaluatedThroughUnix: BASE + 240, lifecyclePartial: false },
      { noTradeMinutes: 1, missingMinutes: 1, evaluatedThroughUnix: through, lifecyclePartial: true },
      { noTradeMinutes: 4, missingMinutes: 1, evaluatedThroughUnix: through, lifecyclePartial: true },
      { noTradeMinutes: 0, missingMinutes: 5, evaluatedThroughUnix: through, lifecyclePartial: true },
      { noTradeMinutes: 0, missingMinutes: 2, evaluatedThroughUnix: BASE + 600, lifecyclePartial: true },
    ]);
    expect(rows[1]).toMatchObject({ real_minutes: 1, expected_minutes: 2, volume: "0.1",
      provenance: { source: "canonical_closed_1m", sourceGeneration: "quality-regression", sourceThroughUnix: through } });
    expect(rows.filter((_, index) => index !== 1).every((row) => row.open === null && row.volume === null)).toBe(true);
  });

  it("scans no-trade markers once for a 1000-key quality page within the unchanged SQL budget", async () => {
    await sql`INSERT INTO gap_verifications(instrument_id,from_ts,to_ts,kind,source)
      SELECT ${instrumentId},to_timestamp(${BASE}+minute*60),to_timestamp(${BASE}+minute*60),'no_trade','repair'
      FROM generate_series(0,1999) minute`.execute(db);
    await sql`ANALYZE gap_verifications`.execute(db);
    const through = BASE + 2000 * 60;
    const projections = Array.from({ length: 1000 }, (_, index) => project(createAccumulator("2m", BASE + index * 120), through));
    const executed = vi.spyOn(db.getExecutor(), "executeQuery");
    const rows = await quality(projections, through);
    expect(rows).toHaveLength(1000);
    for (const row of rows) expect(row.quality).toMatchObject({ noTradeMinutes: 2, missingMinutes: 0 });
    const query = executed.mock.calls.find(([query]) => query.sql.includes("no_trade_minutes"))?.[0];
    if (!query) throw new Error("Quality SQL was not executed");
    executed.mockRestore();
    interface PlanNode { "Relation Name"?: string; "Actual Loops"?: number; Plans?: PlanNode[] }
    const explained = await db.executeQuery<{ "QUERY PLAN": { Plan: PlanNode }[] }>({ ...query,
      sql: `EXPLAIN (ANALYZE, FORMAT JSON) ${query.sql}` });
    const nodes = (node: PlanNode): PlanNode[] => [node, ...(node.Plans ?? []).flatMap(nodes)];
    const markerScans = nodes(explained.rows[0]!["QUERY PLAN"][0]!.Plan).filter((node) => node["Relation Name"] === "gap_verifications");
    expect(markerScans).toHaveLength(1);
    expect(markerScans[0]!["Actual Loops"]).toBe(1); // Old correlated range_agg scans the marker relation 1000 times.
    expect(DEFAULT_AGGREGATION_LIMITS.statementTimeoutMs).toBe(5000);
  });

  it("persists a completely no-trade bucket as null OHLCV, not real-complete despite missingMinutes zero", async () => {
    await mark(0, 4);
    await history(["5m"]);
    const rows = await stored("5m");
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ ...NULL_OHLCV, real_minutes: 0, expected_minutes: 5, data_through_unix: null, max_minute_unix: null,
      quality: { noTradeMinutes: 5, missingMinutes: 0 }, provenance: { source: "canonical_closed_1m", version: 1 } });
    expect((await read("5m", 5, true)).candles[0]).toMatchObject({
      candle: null, realComplete: false, timeClosed: true, realMinutes: 0, expectedMinutes: 5, quality: { noTradeMinutes: 5, missingMinutes: 0 },
    });
    expect((await read("5m", 5)).candles).toEqual([]);
  });

  it("persists a genuinely missing empty bucket without inventing no-trade or prices", async () => {
    await history(["5m"]);
    expect(await stored("5m")).toMatchObject([{ ...NULL_OHLCV, real_minutes: 0, expected_minutes: 5,
      quality: { noTradeMinutes: 0, missingMinutes: 5 } }]);
    expect((await read("5m", 5, true)).candles).toMatchObject([{ candle: null, realComplete: false, dataThroughUnix: null,
      quality: { noTradeMinutes: 0, missingMinutes: 5 } }]);
    expect((await read("5m", 5)).candles).toEqual([]);
  });

  it.each([true, false])("persists every consecutive interior empty bucket in one multi-TF pass (noTrade=%s)", async (noTrade) => {
    await insertCandles(db, instrumentId, [candle(0), candle(29)]);
    if (noTrade) await mark(1, 28);
    const scans: { cursor: number; timeframes: string[] }[] = [];
    const w = worker({ afterRead: (job) => { scans.push({ cursor: Number(job.cursor_unix), timeframes: job.timeframes }); return Promise.resolve(); } });
    const job = await history(["2m", "5m", "10m"], 0, 30, w);
    expect(job.timeframes).toEqual(["2m", "5m", "10m"]);
    expect(scans.length).toBeGreaterThan(0);
    expect(scans.every((scan) => JSON.stringify(scan.timeframes) === JSON.stringify(job.timeframes))).toBe(true);
    expect(scans.map((scan) => scan.cursor)).toEqual(scans.map((scan) => scan.cursor).sort((a, b) => a - b));
    for (const [timeframe, minutes] of [["2m", 2], ["5m", 5], ["10m", 10]] as const) {
      const rows = await stored(timeframe);
      const opens = Array.from({ length: 30 / minutes }, (_, index) => String(BASE + index * minutes * 60));
      expect.soft(rows.map((row) => row.open_time_unix), `${timeframe}: all traversed coverage buckets must exist`).toEqual(opens);
      const interior = rows.filter((row) => Number(row.open_time_unix) > BASE && Number(row.end_time_unix) < BASE + 1800);
      expect.soft(interior.length, `${timeframe}: consecutive empty interior count`).toBe(30 / minutes - 2);
      for (const row of interior) {
        expect(row).toMatchObject({ ...NULL_OHLCV, real_minutes: 0, expected_minutes: minutes, data_through_unix: null, max_minute_unix: null,
          quality: { noTradeMinutes: noTrade ? minutes : 0, missingMinutes: noTrade ? 0 : minutes } });
      }
      expect.soft((await read(timeframe, 30, true)).candles.length, `${timeframe}: saved coverage read`).toBe(opens.length);
      expect((await read(timeframe)).candles).toEqual([]);
    }
    expect(await db.selectFrom("candles").select("open_time").where("instrument_id", "=", instrumentId).execute()).toHaveLength(2);
  });

  it("merges overlapping no-trade markers but keeps uncovered minutes missing in an all-empty mixed bucket", async () => {
    await mark(0, 1);
    await mark(1, 2);
    await history(["5m"]);
    expect(await stored("5m")).toMatchObject([{ ...NULL_OHLCV, real_minutes: 0, expected_minutes: 5,
      quality: { noTradeMinutes: 3, missingMinutes: 2 } }]);
    expect((await read("5m", 5, true)).candles[0]).toMatchObject({ candle: null, realComplete: false,
      quality: { noTradeMinutes: 3, missingMinutes: 2 } });
    expect((await read("5m", 5)).candles).toEqual([]);
  });

  it("keeps partial boundary OHLCV real-only and full bucket denominators separate from markers", async () => {
    await insertCandles(db, instrumentId, [candle(1), candle(4, { open: "11", high: "14", low: "10", close: "13", volume: "0.2", quoteTurnover: "2.45" }), candle(6)]);
    await mark(0, 2);
    await mark(7, 8);
    const job = await history(["5m"], 1, 9);
    expect(job).toMatchObject({ fromUnix: BASE + 60, toUnix: BASE + 540, effectiveFromUnix: BASE, effectiveToUnix: BASE + 600 });
    const rows = (await read("5m", 10, true)).candles;
    expect(rows).toHaveLength(2);
    expect(rows[0]).toMatchObject({ realMinutes: 2, expectedMinutes: 5, realComplete: false, dataThroughUnix: null, maxMinuteUnix: BASE + 240,
      candle: { open: "10", high: "14", low: "9", close: "13", volume: "0.3", quoteTurnover: "3.6" }, quality: { noTradeMinutes: 2, missingMinutes: 1 } });
    expect(rows[1]).toMatchObject({ realMinutes: 1, expectedMinutes: 5, dataThroughUnix: null,
      candle: { open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.15" }, quality: { noTradeMinutes: 2, missingMinutes: 2 } });
    expect((await read("5m", 10)).candles).toEqual([]);
  });

  it("replaces empty no-trade coverage with late real minutes without rewriting markers or treating them as real", async () => {
    await mark(0, 4);
    await history(["5m"]);
    const baseline = (await stored("5m"))[0]!;
    const markers = await db.selectFrom("gap_verifications").selectAll().where("instrument_id", "=", instrumentId).execute();
    await insertCandles(db, instrumentId, [candle(2)]);
    const w = worker();
    await w.pollOnce(20);
    expect(errors).toEqual([]);
    const partial = (await stored("5m"))[0]!;
    expect(partial).toMatchObject({ real_minutes: 1, expected_minutes: 5, open: "10", high: "12", low: "9", close: "11", volume: "0.1",
      data_through_unix: null, quality: { noTradeMinutes: 4, missingMinutes: 0 } });
    expect(BigInt(partial.revision)).toBeGreaterThan(BigInt(baseline.revision));
    expect((await read("5m", 5)).candles).toEqual([]);
    await insertCandles(db, instrumentId, [0, 1, 3, 4].map((minute) => candle(minute)));
    await w.pollOnce(20);
    expect(errors).toEqual([]);
    expect((await read("5m", 5)).candles).toMatchObject([{ realComplete: true, realMinutes: 5, expectedMinutes: 5,
      dataThroughUnix: BASE + 300, candle: { volume: "0.5", quoteTurnover: "5.75" }, quality: { noTradeMinutes: 0, missingMinutes: 0 } }]);
    expect(await db.selectFrom("gap_verifications").selectAll().where("instrument_id", "=", instrumentId).execute()).toEqual(markers);
  });

  it("bounds a sparse gap page, checkpoints its retained dependency, and publishes all remaining coverage after restart", async () => {
    const concurrent = process.env.HISTORY_TEST_CONCURRENT === "1";
    const span = concurrent ? 3200 : 400;
    let now = BASE + span * 60;
    if (concurrent) {
      liveId = await ensureInstrument(db, {
        exchangeCode: "bybit", category: "linear", symbol: `LIVE${randomUUID().replaceAll("-", "").toUpperCase()}USDT`,
      });
      await insertCandles(db, liveId, [candle(span - 1)]);
      await setCollectionTarget(db, liveId, true);
      const initial = new AggregationWorker(db, LIMITS, () => now, error => errors.push(error));
      workers.push(initial);
      await initial.pollOnce(1);
      await initial.stop();
    }
    await insertCandles(db, instrumentId, [candle(0), candle(span - 1)]);
    await mark(1, span - 2);
    const measured = process.env.HISTORY_TEST_MEMORY === "measured";
    const owner = measured ? configuredHistoryOwner(process.env.HISTORY_DISPATCH_DIR) : undefined;
    if (measured) expect(owner).toBeDefined();
    const admission = owner && vi.spyOn(owner, "runPage");
    const makeWorker = (dispatcher?: HistoryOwner, resume?: typeof saved) => {
      const instance = new AggregationWorker(db, LIMITS, () => now, (error) => errors.push(error), {
        afterRead: async current => {
          if (current.kind === "live") return;
          if (dispatcher && process.env.HISTORY_TEST_BARRIER && (!concurrent || instance === first)) {
            const socket = createConnection(process.env.HISTORY_TEST_BARRIER);
            socket.setTimeout(4000, () => socket.destroy(new Error("SHORT barrier timeout")));
            let reply = "";
            for await (const chunk of socket) reply += chunk;
            expect(reply).toBe("R");
          }
          if (!resume) return;
          expect(current.id).toBe(resume.id);
          expect(current.cursor_unix).toBe(resume.cursor_unix);
          expect(current.checkpoint).toEqual(resume.checkpoint);
          resume = undefined;
        },
      }, undefined, dispatcher);
      workers.push(instance);
      return instance;
    };
    const job = await createAggregationJob(db, {
      instrumentId, timeframes: ["2m", "5m"], fromUnix: BASE, toUnix: BASE + span * 60, idempotencyKey: randomUUID(),
    }, LIMITS);
    const first = makeWorker(owner);
    await first.pollOnce(1);
    const saved = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
    expect(saved.status).toBe("queued");
    expect(Number(saved.cursor_unix)).toBeGreaterThan(BASE);
    expect(Number(saved.cursor_unix)).toBeLessThan(BASE + span * 60);
    expect(saved.checkpoint).toMatchObject({ version: 1, accumulators: { "5m": { observedMinutes: 0 } } });
    const firstRows = await stored("2m");
    expect(firstRows.length).toBeGreaterThan(1);
    expect(firstRows.length).toBeLessThanOrEqual(128);
    expect(firstRows.every((row) => Number(row.end_time_unix) <= Number(saved.cursor_unix))).toBe(true);
    const fence = await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", job.id).executeTakeFirstOrThrow();
    expect(Number(fence.from_unix)).toBeLessThan(Number(saved.cursor_unix)); // Retained 5m bucket prefix is still fenced.
    expect(fence.to_unix).toBe(saved.cursor_unix);
    await first.stop();

    const resumed = makeWorker(concurrent ? owner : undefined, saved);
    if (liveId !== undefined) {
      const liveQuery = db.selectFrom("aggregation_jobs").select("cursor_unix")
        .where("instrument_id", "=", liveId).where("kind", "=", "live");
      const live = () => liveQuery.executeTakeFirstOrThrow();
      expect(Number((await live()).cursor_unix)).toBe(now);
      const started = performance.now();
      await insertCandles(db, liveId, [candle(span)]);
      now += 60;
      await resumed.pollOnce(1);
      expect(Number((await live()).cursor_unix)).toBe(now);
      console.log("Live insert to committed cursor ms", (performance.now() - started).toFixed(2));
      expect((await getAggregationJob(db, job.id)).cursorUnix).toBe(Number(saved.cursor_unix));
    }
    for (let page = 0; page < 20 && (await getAggregationJob(db, job.id)).status !== "done"; page += 1) {
      await resumed.pollOnce(1);
    }
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", cursorUnix: BASE + span * 60 });
    if (concurrent) {
      expect(admission!.mock.calls.length).toBeGreaterThan(2);
      console.log("Concurrent history pages", admission!.mock.calls.length);
    } else if (admission) expect(admission).toHaveBeenCalledTimes(1);
    expect(errors).toEqual([]);
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", job.id).execute()).toEqual([]);
    for (const [timeframe, minutes] of [["2m", 2], ["5m", 5]] as const) {
      const rows = await stored(timeframe);
      expect(rows.map((row) => row.open_time_unix)).toEqual(Array.from({ length: span / minutes }, (_, index) => String(BASE + index * minutes * 60)));
      expect(rows.slice(1, -1)).toMatchObject(Array.from({ length: rows.length - 2 }, () => ({
        ...NULL_OHLCV, real_minutes: 0, expected_minutes: minutes, quality: { noTradeMinutes: minutes, missingMinutes: 0 },
      })));
    }
  });

  it.each([false, true])("budgets the 31-May ALL11TF request from relevant bucket floors, while retaining needed monthly raw input (prefix=%s)", async (prefix) => {
    const from = Date.parse("2026-05-31T00:00:00Z") / 1000;
    const month = bucketBounds("1M", from).openTimeUnix;
    const earlier = prefix ? Array.from({ length: 5 }, (_, minute) => ({ ...candle(0), openTime: new Date((month + minute * 60) * 1000) })) : [];
    await insertCandles(db, instrumentId, [...earlier, ...[0, 1].map((minute) => ({ ...candle(0), openTime: new Date((from + minute * 60) * 1000) }))]);
    if (prefix) await insertNoTradeVerification(db, {
      instrumentId, fromTs: new Date(month * 1000), toTs: new Date((month + 4 * 60) * 1000), source: "repair",
    });
    const rawBefore = await db.selectFrom("candle_insert_heads").selectAll().where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow();
    let reads = 0;
    const w = new AggregationWorker(db, LIMITS, () => from + 180, (error) => errors.push(error), {
      afterRead: () => { reads += 1; return Promise.resolve(); },
    });
    workers.push(w);
    const job = await createAggregationJob(db, {
      instrumentId, timeframes: [...TIMEFRAMES], fromUnix: from, toUnix: from + 120, idempotencyKey: randomUUID(),
    }, LIMITS);
    expect(job.effectiveFromUnix).toBe(month);
    for (let page = 0; page < 4 && (await getAggregationJob(db, job.id)).status !== "done"; page += 1) await w.pollOnce(1);
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", cursorUnix: from + 180 });
    expect(reads).toBe(prefix ? 3 : 1); // Raw pages, not hundreds of empty pre-request short-TF pages.
    expect(errors).toEqual([]);
    expect(await stored("2m")).toMatchObject([{ open_time_unix: String(from), real_minutes: 2, volume: "0.2" }]);
    const monthly = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", instrumentId)
      .where("timeframe", "=", "1M").executeTakeFirstOrThrow();
    expect(monthly).toMatchObject({ open_time_unix: String(month), real_minutes: prefix ? 7 : 2,
      volume: prefix ? "0.7" : "0.2", quality: { noTradeMinutes: 0 } });
    expect(await db.selectFrom("candle_insert_heads").selectAll().where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow()).toEqual(rawBefore);
  });

  it("does not spend short-TF output pages on the irrelevant January month tail", async () => {
    const from = Date.parse("2024-01-01T00:00:00Z") / 1000;
    const end = bucketBounds("1M", from).endTimeUnix;
    await insertCandles(db, instrumentId, [0, 1].map((minute) => ({ ...candle(0), openTime: new Date((from + minute * 60) * 1000) })));
    let reads = 0;
    const w = new AggregationWorker(db, LIMITS, () => end + 86400, (error) => errors.push(error), {
      afterRead: () => { reads += 1; return Promise.resolve(); },
    });
    workers.push(w);
    const job = await createAggregationJob(db, {
      instrumentId, timeframes: [...TIMEFRAMES], fromUnix: from, toUnix: from + 120, idempotencyKey: randomUUID(),
    }, LIMITS);
    for (let page = 0; page < 3 && (await getAggregationJob(db, job.id)).status !== "done"; page += 1) await w.pollOnce(1);
    expect(await getAggregationJob(db, job.id)).toMatchObject({ status: "done", cursorUnix: end });
    expect(reads).toBe(1);
    expect(errors).toEqual([]);
    for (const timeframe of TIMEFRAMES) {
      expect(await stored(timeframe)).toMatchObject([{ open_time_unix: String(from), real_minutes: 2, volume: "0.2" }]);
    }
    expect(await stored("1M")).toMatchObject([{ expected_minutes: 44640, quality: { missingMinutes: 44638 } }]);
  });

  it("preserves saved August OHLCV when September weekly/monthly live starts from the shared August week prefix", async () => {
    const august = Date.parse("2024-08-01T00:00:00Z") / 1000;
    const september = bucketBounds("1M", august).endTimeUnix;
    await insertCandles(db, instrumentId, [{ ...candle(0), openTime: new Date(august * 1000) }]);
    const w = new AggregationWorker(db, LIMITS, () => september + 60, (error) => errors.push(error));
    workers.push(w);
    const job = await createAggregationJob(db, {
      instrumentId, timeframes: ["1M"], fromUnix: august, toUnix: august + 60, idempotencyKey: randomUUID(),
    }, LIMITS);
    await w.pollOnce(1);
    expect((await getAggregationJob(db, job.id)).status).toBe("done");
    const saved = (await stored("1M"))[0]!;
    expect(saved).toMatchObject({ open_time_unix: String(august), real_minutes: 1, volume: "0.1" });
    await insertCandles(db, instrumentId, [{ ...candle(0), openTime: new Date(september * 1000) }]);
    await setCollectionTarget(db, instrumentId, true);
    await w.pollOnce(1);
    const live = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(Number(live.effective_from_unix)).toBe(bucketBounds("1w", september).openTimeUnix); // 26 August.
    expect((await stored("1M")).find((row) => row.open_time_unix === String(august))).toEqual(saved);
    const heads = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", instrumentId).execute();
    expect(heads.find((head) => head.timeframe === "1M")).toMatchObject({ open_time_unix: String(september), real_minutes: 1, volume: "0.1" });
    expect(errors).toEqual([]);
  });

  it("isolates planner failure from existing live progress, honors pressure, and retries the durable plan with ingest absent", async () => {
    let now = BASE + 60, allowed = true;
    const makeWorker = () => {
      const instance = new AggregationWorker(db, LIMITS, () => now, (error) => errors.push(error), { canRunHistory: () => allowed });
      workers.push(instance);
      return instance;
    };
    await insertCandles(db, instrumentId, [candle(0)]);
    await setCollectionTarget(db, instrumentId, true);
    const initial = makeWorker();
    await initial.pollOnce(1);
    await initial.stop();
    expect(liveProgress((await db.selectFrom("aggregation_jobs").select("checkpoint").where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow()).checkpoint)?.phase).toBe("fresh");
    const rawChoice = await db.selectFrom("collection_targets").select(["instrument_id", "enabled"]).where("instrument_id", "=", instrumentId).execute();
    const plan = await db.insertInto("backfill_plans").values({ from_ts: at(0), to_ts: at(0), status: "active", workflow_version: 1,
      requested_by: "gap-planner-test", idempotency_key: randomUUID(), request_hash: null }).returning("id").executeTakeFirstOrThrow();
    try {
      await db.insertInto("backfill_plan_items").values({ plan_id: plan.id, instrument_id: instrumentId, status: "pending", job_id: null,
        error: null, aggregation_job_id: null, aggregation_error: null }).execute();
      const failure = new Error("injected planner SQL/lock timeout");
      const dispatch = vi.spyOn(backfillPlans, "topUpBackfillPlans").mockRejectedValueOnce(failure);
      now = BASE + 120;
      await insertCandles(db, instrumentId, [candle(1)]);
      const failing = makeWorker();
      await expect(failing.pollOnce(1)).resolves.toBe(1);
      await failing.stop();
      expect((await read("2m", 2)).candles[0]).toMatchObject({ realComplete: true, realMinutes: 2 });
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ cause: failure });
      expect(dispatch).toHaveBeenCalledTimes(1);
      expect(await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", plan.id).executeTakeFirstOrThrow())
        .toMatchObject({ status: "pending", aggregation_job_id: null });

      allowed = false;
      now = BASE + 180;
      await insertCandles(db, instrumentId, [candle(2)]);
      const retry = makeWorker();
      await retry.pollOnce(1);
      expect(dispatch).toHaveBeenCalledTimes(1);
      const live = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow();
      expect(Number(live.cursor_unix)).toBe(now);
      expect(await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", plan.id).executeTakeFirstOrThrow())
        .toMatchObject({ status: "pending", aggregation_job_id: null });
      allowed = true;
      await retry.pollOnce(1);
      await retry.stop(); // Owns/drains the independent planner as well as fresh pages.
      expect(dispatch).toHaveBeenCalledTimes(2);
      expect(errors).toHaveLength(1);
      expect(await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", plan.id).executeTakeFirstOrThrow())
        .toMatchObject({ raw_ready: true, aggregation_job_id: expect.any(String) as string });
      expect(await db.selectFrom("collection_targets").select(["instrument_id", "enabled"]).where("instrument_id", "=", instrumentId).execute()).toEqual(rawChoice);
    } finally {
      await Promise.all(workers.map((instance) => instance.stop()));
      await db.deleteFrom("backfill_plan_items").where("plan_id", "=", plan.id).execute();
      await db.deleteFrom("backfill_plans").where("id", "=", plan.id).execute();
    }
  });

  it("runs a slow planner single-flight after fresh turns and drains it on stop without blocking live cursors", async () => {
    const entered = deferred(), release = deferred();
    let now = BASE + 60, allowed = true, firstFinished = false;
    await insertCandles(db, instrumentId, [candle(0)]);
    await setCollectionTarget(db, instrumentId, true);
    const initial = new AggregationWorker(db, LIMITS, () => now, (error) => errors.push(error)); workers.push(initial);
    await initial.pollOnce(1); await initial.stop();
    expect(liveProgress((await db.selectFrom("aggregation_jobs").select("checkpoint").where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow()).checkpoint)?.phase).toBe("fresh");
    const dispatch = vi.spyOn(backfillPlans, "topUpBackfillPlans").mockImplementation(async () => {
      entered.resolve(); await release.promise; return { enqueued: 0, failed: 0 };
    });
    const w = new AggregationWorker(db, LIMITS, () => now, (error) => errors.push(error), { canRunHistory: () => allowed });
    workers.push(w);
    const first = w.pollOnce(1).then(() => { firstFinished = true; });
    try {
      await entered.promise;
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(firstFinished).toBe(true);
      now = BASE + 120;
      await insertCandles(db, instrumentId, [candle(1)]);
      await w.pollOnce(1);
      expect((await read("2m", 2)).candles[0]).toMatchObject({ realComplete: true });
      expect(dispatch).toHaveBeenCalledTimes(1);
      allowed = false;
      now = BASE + 180;
      await insertCandles(db, instrumentId, [candle(2)]);
      await w.pollOnce(1);
      const live = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow();
      expect(Number(live.cursor_unix)).toBe(now);
      let stopped = false;
      const stopping = w.stop().then(() => { stopped = true; });
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(stopped).toBe(false);
      release.resolve();
      await stopping;
      expect(stopped).toBe(true);
      expect(await w.pollOnce(1)).toBe(0);
      expect(dispatch).toHaveBeenCalledTimes(1);
      expect(errors).toEqual([]);
    } finally {
      release.resolve();
      await first;
      await w.stop();
    }
  });

  it("bounds real planner-lock contention with the production max:1 pool and SQL timeout, then advances unrelated live work", async () => {
    const statementTimeoutMs = DEFAULT_AGGREGATION_LIMITS.statementTimeoutMs; // Same committed 5000ms default as config.ts/index.ts.
    const scoped = new URL(DATABASE_URL!);
    scoped.searchParams.set("options", `-c search_path=${schema}`);
    const applicationName = `aggregation-max1-${randomUUID().slice(0, 8)}`;
    const single = createDb(scoped.toString(), { max: 1, statementTimeoutMs, applicationName });
    const control = createDb(scoped.toString(), { max: 1, statementTimeoutMs, applicationName: `${applicationName}-lock` });
    const locked = deferred(), release = deferred();
    let now = BASE + 60, allowed = false;
    let planId: number | undefined, blockedInstrumentId: number | undefined, holding: Promise<void> | undefined;
    const w = new AggregationWorker(single, LIMITS, () => now, (error) => errors.push(error), { canRunHistory: () => allowed });
    workers.push(w);
    try {
      const connection = await sql<{ pid: number; timeout_ms: string }>`SELECT pg_backend_pid() pid,
        (extract(epoch FROM current_setting('statement_timeout')::interval)*1000)::text timeout_ms`.execute(single);
      const pid = connection.rows[0]!.pid;
      expect(Number(connection.rows[0]!.timeout_ms)).toBe(5000);
      await insertCandles(db, instrumentId, [candle(0)]);
      await setCollectionTarget(db, instrumentId, true);
      const initial = new AggregationWorker(single, LIMITS, () => now, (error) => errors.push(error)); workers.push(initial);
      await initial.pollOnce(1); await initial.stop(); // Bootstrap is background work: settle it before the pressure/fault experiment.
      expect(liveProgress((await db.selectFrom("aggregation_jobs").select("checkpoint").where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow()).checkpoint)?.phase).toBe("fresh");
      expect(errors).toEqual([]);
      blockedInstrumentId = await ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: `PLANLOCK${randomUUID().replaceAll("-", "")}USDT` });
      const plan = await db.insertInto("backfill_plans").values({ from_ts: at(0), to_ts: at(0), status: "active", workflow_version: 1,
        requested_by: "gap-max1-lock-test", idempotency_key: randomUUID(), request_hash: null }).returning("id").executeTakeFirstOrThrow();
      planId = plan.id;
      await db.insertInto("backfill_plan_items").values({ plan_id: plan.id, instrument_id: blockedInstrumentId, status: "pending", job_id: null,
        error: null, aggregation_job_id: null, aggregation_error: null }).execute();
      holding = control.transaction().execute(async (tx) => {
        await tx.selectFrom("backfill_plans").select("id").where("id", "=", plan.id).forUpdate().executeTakeFirstOrThrow();
        locked.resolve();
        await release.promise;
      });
      await Promise.race([locked.promise, holding]);
      allowed = true;
      await w.pollOnce(1); // Real dispatcher, not a deferred mock: it now waits for the plan row.
      let observedLock = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const state = await sql<{ waiting: boolean; connections: string }>`SELECT EXISTS(
          SELECT 1 FROM pg_stat_activity WHERE pid=${pid} AND wait_event_type='Lock'
            AND query LIKE '%backfill_plans%' AND query LIKE '%for update%'
            AND cardinality(pg_blocking_pids(pid))>0) waiting,
          (SELECT count(*)::text FROM pg_stat_activity WHERE application_name=${applicationName}) connections`.execute(db);
        expect(state.rows[0]!.connections).toBe("1");
        if (state.rows[0]!.waiting) { observedLock = true; break; }
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      expect(observedLock).toBe(true);
      allowed = false; // Do not start another planner batch after this one times out.
      now = BASE + 120;
      await insertCandles(db, instrumentId, [candle(1)]); // Independent raw-writer connection/instrument.
      const started = performance.now();
      await expect(w.pollOnce(1)).resolves.toBe(1);
      const freshDelayMs = Math.round(performance.now() - started);
      expect(freshDelayMs).toBeGreaterThan(statementTimeoutMs / 2);
      expect(freshDelayMs).toBeLessThan(statementTimeoutMs + 1500);
      expect((await read("2m", 2)).candles[0]).toMatchObject({ realComplete: true, realMinutes: 2, candle: { volume: "0.2" } });
      const live = await db.selectFrom("aggregation_jobs").select("cursor_unix").where("instrument_id", "=", instrumentId).where("kind", "=", "live").executeTakeFirstOrThrow();
      expect(Number(live.cursor_unix)).toBe(now);
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ message: "Aggregation history planner failed", cause: { code: "57014" } });
      expect(await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", plan.id).executeTakeFirstOrThrow())
        .toMatchObject({ status: "pending", job_id: null, aggregation_job_id: null, error: null, aggregation_error: null });
      expect(await db.selectFrom("backfill_plans").select("status").where("id", "=", plan.id).executeTakeFirstOrThrow()).toEqual({ status: "active" });
      const stopStarted = performance.now();
      await w.stop();
      const stopDelayMs = Math.round(performance.now() - stopStarted);
      expect(stopDelayMs).toBeLessThan(1000);
      await single.destroy();
      const remaining = await sql<{ n: string }>`SELECT count(*)::text n FROM pg_stat_activity WHERE application_name=${applicationName}`.execute(db);
      expect(remaining.rows[0]!.n).toBe("0");
      process.stdout.write(`aggregation max:1 real-lock measurement ${JSON.stringify({
        statementTimeoutMs, freshDelayMs, stopDelayMs, liveCursorUnix: Number(live.cursor_unix), plannerErrors: errors.length,
      })}\n`);
    } finally {
      release.resolve();
      try {
        await holding;
      } finally {
        try {
          await w.stop();
        } finally {
          await Promise.all([single.destroy(), control.destroy()]);
          if (planId !== undefined) {
            await db.deleteFrom("backfill_plan_items").where("plan_id", "=", planId).execute();
            await db.deleteFrom("backfill_plans").where("id", "=", planId).execute();
          }
          if (blockedInstrumentId !== undefined) {
            await db.deleteFrom("backfill_jobs").where("instrument_id", "=", blockedInstrumentId).execute();
            await db.deleteFrom("instruments").where("id", "=", blockedInstrumentId).execute();
          }
        }
      }
    }
  }, 15_000); // Includes the real configured 5s server timeout and deterministic cleanup.
});
