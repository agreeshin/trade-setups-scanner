import { randomUUID } from "node:crypto";
import { HistoryOwner } from "../../src/aggregation/history-owner.js";
import Fastify from "fastify";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { sql, type Kysely } from "kysely";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { createApiKeyGuard } from "../../src/auth.js";
import { registerAggregationRoutes } from "../../src/routes/aggregation.js";
import { AggregationWorker, CatchupCapacity, HistoryPageMemory, aggregationPageBudget } from "../../src/aggregation/runtime.js";
import { bucketBounds, createAccumulator, TIMEFRAMES } from "../../src/aggregation/model.js";
import { DEFAULT_AGGREGATION_LIMITS, aggregationBudget, cancelAggregationJob, createAggregationJob, getLiveOverview, listAggregationTargets, liveProgress, reconcileCollectionTargets, recoverFailedLiveJob, type LiveOverview } from "../../src/aggregation/storage.js";
import { setCollectionTarget, setCollectionTargets } from "../../src/ingest/continuous.js";
import { cancelBackfillRequest, DEFAULT_BACKFILL_ADMISSION_LIMITS, requestBackfill, runBackfillJobOnce } from "../../src/ingest/backfill.js";
import type { BybitClient } from "../../src/ingest/bybit.js";
import { ensureInstrument, ensureInstruments } from "../../src/storage/instruments.js";
import { insertCandleBatch, insertCandles, readCandles } from "../../src/storage/candles.js";

const URL = process.env.AGGREGATION_LIVE_TEST_DATABASE_URL;
const BASE = Date.parse("2024-05-31T12:00:00Z") / 1000;
const limits = { ...DEFAULT_AGGREGATION_LIMITS, pageSize: 3, rawReserveBytes: 0 };

it("drains a fresh burst past 64 pages on startup but keeps manual polls bounded", async () => {
  const worker = new AggregationWorker({} as Kysely<MarketDataDB>, { ...limits, tickMs: 60000 },
    undefined, undefined, { liveOnly: true });
  let pending = 129;
  const lane = worker as unknown as { claim(): Promise<unknown>; runPage(): Promise<void> };
  const claim = vi.spyOn(lane, "claim").mockImplementation(() => Promise.resolve(pending ? { fresh: true } : undefined));
  vi.spyOn(lane, "runPage").mockImplementation(() => { pending--; return Promise.resolve(); });
  try {
    expect(await worker.pollOnce()).toBe(64);
    worker.start();
    // Join the automatic poll before it yields its first page.
    expect(await worker.pollOnce()).toBe(65);
    expect(claim).toHaveBeenCalledTimes(130);
  } finally { await worker.stop(); }
  expect(await worker.pollOnce()).toBe(0);
});

describe.skipIf(!URL)("raw-authoritative saved live aggregation", () => {
  const schema = `aggregation_live_${randomUUID().replaceAll("-", "")}`;
  let root: Kysely<MarketDataDB>, db: Kysely<MarketDataDB>;
  let id: number, scopedUrl: string;
  const ids: number[] = [], workers: AggregationWorker[] = [], errors: unknown[] = [];
  beforeAll(async () => {
    root = createDb(URL!);
    await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root);
    const scoped = new globalThis.URL(URL!); scoped.searchParams.set("options", `-c search_path=${schema}`);
    scopedUrl = scoped.toString();
    db = createDb(scopedUrl, { max: 5, statementTimeoutMs: 5000, prepareAggregationWrites: true });
    const migration = await createMigrator(db).migrateToLatest();
    if (migration.error) throw new Error("Live migration failed", { cause: migration.error });
  });
  const instrument = async () => {
    const value = await ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: `LIVE${randomUUID().replaceAll("-", "")}USDT` });
    ids.push(value); return value;
  };
  beforeEach(async () => { errors.length = 0; id = await instrument(); });
  afterEach(async () => {
    await Promise.all(workers.splice(0).map((worker) => worker.stop()));
    if (ids.length) {
      for (const table of ["aggregation_jobs", "aggregation_heads", "aggregated_candles", "aggregation_dirty", "aggregation_targets", "collection_targets",
        "gap_verifications", "candle_conflicts", "candles", "backfill_jobs"] as const) await db.deleteFrom(table).where("instrument_id", "in", ids).execute();
      await db.deleteFrom("instruments").where("id", "in", ids.splice(0)).execute();
    }
  });
  afterAll(async () => { try { await db?.destroy(); } finally { if (root) { try { await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root); } finally { await root.destroy(); } } } });
  const worker = (now = BASE + 120, canRunHistory = () => true, afterRead?: NonNullable<ConstructorParameters<typeof AggregationWorker>[4]>["afterRead"]) => {
    const value = new AggregationWorker(db, limits, () => now, (error) => errors.push(error), { canRunHistory, ...(afterRead ? { afterRead } : {}) });
    workers.push(value); return value;
  };
  const seed = (times: number[]) => insertCandles(db, id, times.map((time) => ({ openTime: new Date(time * 1000), open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.1" })));

  it.each([false, true])("consumes an intermediate minute without waiting for the timer (repair first: %s)", async (repairFirst) => {
    await seed([BASE, BASE + 60]);
    await setCollectionTarget(db, id, true);
    await worker(BASE + 120).pollOnce(16);
    const now = BASE + 181;
    const fresh = new AggregationWorker(db, limits, () => now, e => errors.push(e), { liveOnly: true });
    workers.push(fresh);
    // The timer fired before the source committed, so live went back to sleep.
    await sql`UPDATE aggregation_jobs SET not_before=now() WHERE kind='live' AND instrument_id=${id}`.execute(db);
    expect(await fresh.pollOnce(1)).toBe(1);
    expect(await fresh.pollOnce(1)).toBe(0);
    await seed([BASE + 120]);
    if (repairFirst) await db.transaction().execute(async tx => {
      await sql`SELECT id FROM aggregation_jobs WHERE kind='live' AND instrument_id=${id} FOR UPDATE`.execute(tx);
      await worker(now).pollOnce(8);
      expect(await db.selectFrom("aggregation_dirty").select("instrument_id").where("instrument_id", "=", id).execute()).toEqual([]);
    });
    expect(await fresh.pollOnce(1)).toBe(1);
    const job = await db.selectFrom("aggregation_jobs").select("cursor_unix").where("kind", "=", "live")
      .where("instrument_id", "=", id).executeTakeFirstOrThrow();
    expect(Number(job.cursor_unix)).toBe(BASE + 180);
    expect(await fresh.pollOnce(1)).toBe(0);
    expect(errors).toEqual([]);
  });

  it("prepares both frequent upserts again on a new aggregation connection", async () => {
    await seed([BASE]);
    await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(16);
    for (const offset of [60, 180]) {
      const pool = createDb(scopedUrl, { max: 1, prepareAggregationWrites: true });
      const lane = new AggregationWorker(pool, limits, () => BASE + offset + 60, e => errors.push(e), { liveOnly: true });
      try {
        const names = async () => (await sql<{name:string}>`SELECT name FROM pg_prepared_statements ORDER BY name`.execute(pool)).rows.map(r => r.name);
        expect(await names()).toEqual([]);
        await seed([BASE + offset]);
        expect(await lane.pollOnce(1)).toBe(1);
        expect(errors).toEqual([]);
        expect(await names()).toEqual(["agg_closed_1", "agg_heads_11"]);
      } finally { await lane.stop(); await pool.destroy(); }
      if (offset === 60) { await seed([BASE + 120]); await worker(BASE + 180).pollOnce(16); }
    }
  });

  it("preserves exact live decimals and a newer head across another timeframe's rollover", async () => {
    const minute = (at: number) => insertCandles(db, id, [{ openTime: new Date(at * 1000), open: "10", high: "12",
      low: "9", close: "11", volume: "0.123456789012345679", quoteTurnover: "1.358024679135802469" }]);
    const head = (tf: string) => db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id)
      .where("timeframe", "=", tf).executeTakeFirstOrThrow();
    await minute(BASE);
    await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(16);
    expect(await head("2m")).toMatchObject({ volume: "0.123456789012345679", provenance: { sourceThroughUnix: BASE + 60 } });
    await sql`UPDATE aggregation_heads SET provenance=provenance || jsonb_build_object('sourceThroughUnix',${BASE + 180}::bigint)
      WHERE instrument_id=${id} AND timeframe='5m'`.execute(db);
    const newer = await head("5m");
    await minute(BASE + 60);
    await worker(BASE + 120).pollOnce(16);
    expect(await head("5m")).toEqual(newer);
    expect(await head("10m")).toMatchObject({ volume: "0.246913578024691358", quote_turnover: "2.716049358271604938",
      provenance: { sourceThroughUnix: BASE + 120, highTimeUnix: BASE, lowTimeUnix: BASE } });
    expect(await head("2m")).toMatchObject({ open_time_unix: String(BASE + 120), real_minutes: 0, volume: null });
    expect(errors).toEqual([]);
  });

  it("clears published minutes together but preserves locked, newer, partial and late work", async () => {
    const second = await instrument(), locked = await instrument(), partial = await instrument(), late = await instrument();
    const targets = [id, second, locked, partial, late];
    const batch = (at: number) => insertCandleBatch(db, targets.map(instrumentId => ({ instrumentId, candle: {
      openTime: new Date(at * 1000), open: "10", high: "12", low: "9", close: "11", volume: "1", quoteTurnover: "11" } })));
    await batch(BASE);
    await setCollectionTargets(db, targets, true);
    await worker(BASE + 60).pollOnce(32);
    await batch(BASE + 60);
    const runner = new AggregationWorker(db, limits, () => BASE + 120, e => errors.push(e), { liveOnly: true });
    workers.push(runner);
    expect(await runner.pollOnce(16)).toBe(5);
    expect(errors).toEqual([]);
    await sql`DELETE FROM aggregation_heads WHERE instrument_id=${partial} AND timeframe='1M'`.execute(db);
    await sql`SELECT mark_aggregation_dirty(${late},${BASE - 180},${BASE - 120})`.execute(db);
    const pending = async () => (await db.selectFrom("aggregation_dirty").select("instrument_id").orderBy("instrument_id").execute()).map(r => r.instrument_id);
    expect(await pending()).toEqual(targets);
    const lane = runner as unknown as { prepareRepair(): Promise<boolean>; clearPublishedMinute(first:number, through:number): Promise<boolean> };
    await db.transaction().execute(async tx => {
      await sql`SELECT mark_aggregation_dirty(${locked},${BASE + 60},${BASE + 120})`.execute(tx);
      expect(await lane.prepareRepair()).toBe(true);
      expect(await pending()).toEqual([locked, partial, late]);
    });
    expect(await lane.clearPublishedMinute(locked, BASE + 120)).toBe(false);
    expect(await pending()).toEqual([locked, partial, late]);
  });

  it("repairs a late minute behind a repeatedly refreshed dirty prefix", async () => {
    const tail = await instrument();
    const batch = (at: number, targets = [id, tail]) => insertCandleBatch(db, targets.map(instrumentId => ({ instrumentId,
      candle: { openTime: new Date(at * 1000), open: "10", high: "12", low: "9", close: "11", volume: "1", quoteTurnover: "11" } })));
    await batch(BASE);
    for (const instrumentId of [id, tail]) await createAggregationJob(db, { instrumentId, timeframes: ["2m"],
      fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, limits);
    await worker().pollOnce(8);
    const saved = () => db.selectFrom("aggregated_candles").select(["instrument_id", "real_minutes", "revision"])
      .where("instrument_id", "in", [id, tail]).where("timeframe", "=", "2m").where("open_time_unix", "=", String(BASE)).orderBy("instrument_id").execute();
    const before = await saved();
    expect(before.map(row => row.real_minutes)).toEqual([1, 1]);
    await batch(BASE + 60, [tail]);
    const runner = worker(BASE + 600);
    // One background turn per batch: sorting by the refreshed timestamp and ID
    // would always spend that turn on the first instrument.
    for (let minute = 3; minute <= 8; minute++) {
      await batch(BASE + minute * 60);
      await runner.pollOnce(1);
    }
    const during = await saved();
    expect(errors).toEqual([]);
    expect(during[0]).toEqual(before[0]);
    expect(during[1]!.real_minutes).toBe(2);
    expect(during[1]!.revision).not.toBe(before[1]!.revision);
  });

  it("repairs missing and null legacy extrema only in background", async () => {
    await seed([BASE, BASE + 60]);
    await createAggregationJob(db, { instrumentId: id, timeframes: ["2m"], fromUnix: BASE,
      toUnix: BASE + 120, idempotencyKey: randomUUID() }, limits);
    const runner = worker();
    await runner.pollOnce();
    const row = () => db.selectFrom("aggregated_candles").select(["provenance", "revision"])
      .where("instrument_id", "=", id).where("timeframe", "=", "2m").executeTakeFirstOrThrow();
    const before = await row();
    await sql`UPDATE aggregated_candles SET provenance=(provenance-'highTimeUnix') || '{"lowTimeUnix":null}'::jsonb
      WHERE instrument_id=${id} AND timeframe='2m'`.execute(db);
    await worker(BASE + 120, () => false).pollOnce();
    expect((await row()).revision).toBe(before.revision);
    // The 5m stream sorts before 2m in descending primary-key order. Its empty
    // buckets must neither trigger repair nor hide the real candle on the next poll.
    await sql`INSERT INTO aggregated_candles(instrument_id,timeframe,open_time_unix,end_time_unix,
      real_minutes,expected_minutes,quality,provenance)
      SELECT ${id},'5m',${BASE}::bigint-i*300,${BASE}::bigint-(i-1)*300,0,5,'{}','{}'
      FROM generate_series(1,256) i`.execute(db);
    await runner.pollOnce();
    expect((await row()).revision).toBe(before.revision);
    await runner.pollOnce();
    const fixed = await row();
    expect(fixed.provenance).toMatchObject({ highTimeUnix: BASE, lowTimeUnix: BASE });
    await runner.pollOnce();
    expect((await row()).revision).toBe(fixed.revision);
    expect(errors).toEqual([]);
  });

  it("mirrors actual raw writes to all eleven periods without re-enabling old-off onlyMissing choices", async () => {
    const other = await instrument();
    await setCollectionTarget(db, id, false);
    expect(await setCollectionTargets(db, [id, other], true, true)).toBe(1);
    const targets = await listAggregationTargets(db);
    expect(targets.filter((target) => target.instrumentId === id)).toHaveLength(11);
    expect(targets.filter((target) => target.instrumentId === id).every((target) => !target.enabled)).toBe(true);
    expect(targets.filter((target) => target.instrumentId === other && target.enabled)).toHaveLength(11);
    expect(await setCollectionTargets(db, [id, other], true, true)).toBe(0);
    expect(await db.selectFrom("aggregation_jobs").select("id").execute()).toEqual([]);
  });

  it("resolves concurrent insert-only choices atomically without a second authoritative HTF intent", async () => {
    await Promise.all([setCollectionTargets(db, [id], true, true), setCollectionTargets(db, [id], false, true)]);
    const raw = await db.selectFrom("collection_targets").select("enabled").where("instrument_id", "=", id).executeTakeFirstOrThrow();
    expect((await listAggregationTargets(db, id)).every((target) => target.enabled === raw.enabled)).toBe(true);
    await setCollectionTarget(db, id, false);
    expect(await setCollectionTargets(db, [id], true, true)).toBe(0);
    expect((await listAggregationTargets(db, id)).every((target) => !target.enabled)).toBe(true);
  });

  it("reconciles persisted raw intent without enabling raw, creating history or deleting old heads", async () => {
    await db.insertInto("collection_targets").values({ instrument_id: id, enabled: true }).execute();
    await reconcileCollectionTargets(db);
    expect((await listAggregationTargets(db, id)).filter((target) => target.enabled)).toHaveLength(11);
    await db.updateTable("collection_targets").set({ enabled: false }).where("instrument_id", "=", id).execute();
    await reconcileCollectionTargets(db);
    expect((await listAggregationTargets(db, id)).every((target) => !target.enabled)).toBe(true);
    expect(await db.selectFrom("aggregation_jobs").select("id").execute()).toEqual([]);
  });

  it("rejects public legacy HTF writes and serves a bounded authorized saved-state overview", async () => {
    await setCollectionTarget(db, id, true);
    const other = await instrument(); await setCollectionTarget(db, other, false);
    const catchupCapacity = new CatchupCapacity(4, 3);
    const app = Fastify(); registerAggregationRoutes(app, { db, catchupCapacity, requireApiKey: createApiKeyGuard(["live-test-key"]) });
    const headers = { "x-api-key": "live-test-key" };
    try {
      expect((await app.inject({ url: "/v1/aggregates/live" })).statusCode).toBe(401);
      const refused = await app.inject({ method: "PUT", url: `/v1/aggregates/targets/${id}`, headers, payload: { enabled: false } });
      expect(refused.statusCode).toBe(409); expect(refused.json<{ error: string }>().error).toBe("managed_live_targets");
      const page = await app.inject({ url: "/v1/aggregates/live?limit=1", headers });
      expect(page.statusCode, page.body).toBe(200);
      const value = page.json<LiveOverview>();
      expect(value).toMatchObject({ catchupCapacity: { configured: 4, cpuCeiling: 2, limit: 2, busy: 0, lastClaimMs: null, limitedBy: "cpu" } });
      expect(value).toMatchObject({ version: 1, control: "collection_targets", nextAfterInstrumentId: id });
      expect(value.items).toHaveLength(1); expect(value.items[0]).toMatchObject({ instrumentId: id, rawEnabled: true, rawWaiting: true, job: null });
      expect(value.items[0]!.timeframes).toHaveLength(11);
      expect(value.items[0]!.timeframes.every((tf) => tf.head === null && tf.state !== "fresh")).toBe(true);
      await db.insertInto("aggregation_heads").values({ instrument_id: id, timeframe: "2m", open_time_unix: String(BASE), end_time_unix: String(BASE + 120),
        open: "10", high: "12", low: "9", close: "11", volume: "0.1", quote_turnover: "1.1", real_minutes: 1, expected_minutes: 2,
        data_through_unix: String(BASE + 60), max_minute_unix: String(BASE), quality: { missingMinutes: 1 },
        provenance: { source: "canonical_closed_1m", sourceThroughUnix: BASE + 60 } }).execute();
      const saved = await getLiveOverview(db, { instrumentId: id }, BASE + 600);
      expect(saved.items[0]!.timeframes.find((tf) => tf.timeframe === "2m")).toMatchObject({ state: "waiting_raw", head: { stale: true } });
      expect((await app.inject({ url: "/v1/aggregates/live?limit=101", headers })).statusCode).toBe(400);
      const next = await getLiveOverview(db, { afterInstrumentId: id, limit: 1 });
      expect(next.items[0]).toMatchObject({ instrumentId: other, rawEnabled: false });
      expect(await db.selectFrom("aggregation_jobs").select("id").execute()).toEqual([]);
    } finally { await app.close(); }
  });

  it("initializes only current per-TF heads from one shared month prefix and preserves identity on restart", async () => {
    const month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([month, BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    let job = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(liveProgress(job.checkpoint)).toMatchObject({ phase: "fresh", admitted: false });
    const originalId = job.id;
    const heads = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).execute();
    expect(heads).toHaveLength(11);
    for (const tf of TIMEFRAMES) expect(heads.find((head) => head.timeframe === tf)?.open_time_unix).toBe(String(bucketBounds(tf, BASE + 60).openTimeUnix));
    expect(heads.find((head) => head.timeframe === "2m")).toMatchObject({ real_minutes: 1, volume: "0.1" });
    expect(heads.find((head) => head.timeframe === "1M")).toMatchObject({ real_minutes: 2, volume: "0.2" });
    expect(await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).execute()).toEqual([]);
    await seed([BASE + 60]); await worker(BASE + 120).pollOnce(1);
    job = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", originalId).executeTakeFirstOrThrow();
    expect(Number(job.cursor_unix)).toBe(BASE + 120);
    const updated = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).execute();
    expect(updated).toHaveLength(11);
    for (const tf of TIMEFRAMES) {
      const head = updated.find((row) => row.timeframe === tf)!;
      const previous = heads.find((row) => row.timeframe === tf)!;
      expect(BigInt(head.revision)).toBeGreaterThan(BigInt(previous.revision));
      expect(head.open_time_unix).toBe(String(bucketBounds(tf, BASE + 120).openTimeUnix));
    }
    expect(updated.find((head) => head.timeframe === "1M")).toMatchObject({ real_minutes: 3, volume: "0.3" });
    const closeMs = (BASE + 120) * 1000;
    await db.updateTable("instrument_watermarks").set({ latest_received_at: new Date(closeMs + 420) }).where("instrument_id", "=", id).execute();
    await db.updateTable("aggregation_heads").set({ computed_at: new Date(closeMs + 750) }).where("instrument_id", "=", id).execute();
    const overview = await getLiveOverview(db, { instrumentId: id }, BASE + 120);
    expect(overview.items[0]!.rawRegistrationLagMs).toBe(420);
    const periods = overview.items[0]!.timeframes;
    expect(periods.find(tf => tf.timeframe === "1M")?.head?.registrationToHeadMs).toBe(330);
    expect(periods.find(tf => tf.timeframe === "2m")?.head?.registrationToHeadMs).toBeNull();
    expect(overview.items[0]!.timeframes.every((tf) => tf.state === "fresh")).toBe(true);
    expect(overview.items[0]!.timeframes.every((tf) => tf.head?.stale === false)).toBe(true);
    expect(errors).toEqual([]);
  });

  it("rechecks raw intent after waiting on the live owner at publication", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    await seed([BASE + 60]);
    let locked!: () => void;
    const ready = new Promise<void>(resolve => { locked = resolve; });
    let toggle: Promise<void> | undefined;
    await worker(BASE + 120, () => true, async job => {
      toggle = db.transaction().execute(async tx => {
        await tx.selectFrom("aggregation_jobs").select("id").where("id", "=", job.id).forUpdate().executeTakeFirstOrThrow();
        // Isolate raw intent from lease invalidation so the owner check alone cannot pass this test.
        await tx.updateTable("collection_targets").set({ enabled: false }).where("instrument_id", "=", id).execute();
        locked();
        await expect.poll(async () => (await sql<{ waiting: boolean }>`SELECT EXISTS(SELECT 1 FROM pg_stat_activity
          WHERE pg_backend_pid()=ANY(pg_blocking_pids(pid))) waiting`.execute(tx)).rows[0]!.waiting,
        { timeout: 2000, interval: 20 }).toBe(true);
      });
      await Promise.race([ready, toggle]);
    }).pollOnce(1);
    expect(toggle).toBeDefined();
    await toggle;
    expect(await db.selectFrom("aggregation_jobs").select("cursor_unix").where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow()).toEqual({ cursor_unix: String(BASE + 60) });
    expect(await db.selectFrom("aggregated_candles").select("timeframe").where("instrument_id", "=", id).where("open_time_unix", "=", String(BASE)).execute()).toEqual([]);
    expect(errors).toEqual([]);
  });

  it.each(["missing", "changed"])("restarts before reading when the live fence is %s", async reason => {
    await seed([BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    const live = db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live");
    const job = await live.executeTakeFirstOrThrow();
    expect(job.source_generation).not.toBeNull();
    await seed([BASE + 60]);
    if (reason === "missing") await db.deleteFrom("aggregation_fences").where("job_id", "=", job.id).executeTakeFirstOrThrow();
    else await db.updateTable("aggregation_fences").set({ generation: sql`nextval('aggregation_generation_seq')` })
      .where("job_id", "=", job.id).returning("job_id").executeTakeFirstOrThrow();
    let read = false;
    await worker(BASE + 120, () => true, () => { read = true; return Promise.resolve(); }).pollOnce(1);
    expect(read).toBe(false);
    expect(await live.executeTakeFirstOrThrow()).toMatchObject({ id: job.id, status: "queued", source_generation: null,
      checkpoint: { live: { phase: "catchup" } } });
    expect(errors).toEqual([]);
  });

  it("rejects a live publication when the source epoch changes after reading", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true);
    const source = db.updateTable("candle_source_identity").where("id", "=", 1);
    const { epoch } = await db.selectFrom("candle_source_identity").select("epoch").where("id", "=", 1).executeTakeFirstOrThrow();
    try {
      await worker(BASE + 60, () => true, async () => {
        await source.set({ epoch: randomUUID() }).execute();
      }).pollOnce(1);
      expect(errors).toEqual([new Error("Aggregation source epoch changed during publication")]);
      expect(await db.selectFrom("aggregation_heads").select("timeframe").where("instrument_id", "=", id).execute()).toEqual([]);
    } finally {
      await source.set({ epoch }).execute();
    }
  });

  it("raw disable invalidates an active page but retains heads, history and its checkpoint", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    const before = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    const heads = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute();
    await seed([BASE + 60]);
    await worker(BASE + 120, () => true, async () => { await setCollectionTarget(db, id, false); }).pollOnce(1);
    const cancelled = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", before.id).executeTakeFirstOrThrow();
    expect(cancelled).toMatchObject({ status: "cancelled", checkpoint: before.checkpoint, lease_token: null });
    expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute()).toEqual(heads);
    expect((await getLiveOverview(db, { instrumentId: id }, BASE + 120)).items[0]!.timeframes.every((tf) => tf.state === "disabled" && tf.head?.stale)).toBe(true);
    await worker(BASE + 180).pollOnce(1);
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("status", "in", ["queued", "running"]).execute()).toEqual([]);
    expect(errors).toEqual([]);
  });

  it("catches up disabled time from eligible per-TF checkpoints without doubling sums, keeping the resumed ID on worker restart", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    const previous = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    await setCollectionTarget(db, id, false);
    await seed([1, 2, 3, 4, 5, 6].map((n) => BASE + n * 60)); await setCollectionTarget(db, id, true);
    await worker(BASE + 420).pollOnce(1);
    const resumed = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("status", "=", "queued").executeTakeFirstOrThrow();
    expect(resumed.id).not.toBe(previous.id);
    for (let n = 0; n < 10; n += 1) {
      const current = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", resumed.id).executeTakeFirstOrThrow();
      if (liveProgress(current.checkpoint)?.phase === "fresh") break;
      await worker(BASE + 420).pollOnce(1);
    }
    expect(liveProgress((await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", resumed.id).executeTakeFirstOrThrow()).checkpoint)?.phase).toBe("fresh");
    const closed = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).where("timeframe", "=", "2m").orderBy("open_time_unix").execute();
    expect(closed.map((row) => [Number(row.open_time_unix), row.volume])).toEqual([[BASE, "0.2"], [BASE + 120, "0.2"], [BASE + 240, "0.2"]]);
    expect(errors).toEqual([]);
  });

  it("keeps the raw cursor and accumulator until the last minute completes a provisional close", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true);
    // Admit the bucket while open. First admission at BASE + 120 starts the next bucket.
    await worker(BASE + 60).pollOnce(1);
    await worker(BASE + 120).pollOnce(1);
    const job = await db.selectFrom("aggregation_jobs").select(["checkpoint", "cursor_unix"])
      .where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(job.cursor_unix).toBe(String(BASE + 60));
    expect(job.checkpoint).toMatchObject({ accumulators: { "2m": { openTimeUnix: BASE, observedMinutes: 1 } } });
    expect(await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id)
      .where("timeframe", "=", "2m").where("open_time_unix", "=", String(BASE)).executeTakeFirstOrThrow())
      .toMatchObject({ real_minutes: 1, expected_minutes: 2, data_through_unix: String(BASE + 60), volume: "0.1" });
    await seed([BASE + 60]);
    await worker(BASE + 180).pollOnce(1);
    const closed = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id)
      .where("timeframe", "=", "2m").where("open_time_unix", "=", String(BASE)).executeTakeFirst();
    expect(closed).toMatchObject({ real_minutes: 2, expected_minutes: 2, volume: "0.2" });
    expect(errors).toEqual([]);
  });

  it("does not replace another writer's complete candle with a provisional rollover", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    const saved = await db.insertInto("aggregated_candles").values({
      instrument_id: id, timeframe: "2m", open_time_unix: String(BASE), end_time_unix: String(BASE + 120),
      open: "10", high: "12", low: "9", close: "11", volume: "0.2", quote_turnover: "2.2",
      real_minutes: 2, expected_minutes: 2, data_through_unix: String(BASE + 120), max_minute_unix: String(BASE + 60),
      quality: {}, provenance: { highTimeUnix: BASE, lowTimeUnix: BASE },
    }).returningAll().executeTakeFirstOrThrow();
    await worker(BASE + 120).pollOnce(1);
    expect(await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id)
      .where("timeframe", "=", "2m").executeTakeFirstOrThrow()).toEqual(saved);
    expect(errors).toEqual([]);
  });

  it("new periods do not inherit another legacy period's older checkpoint floor", async () => {
    await seed([-4, -3, -2, -1, 0].map((n) => BASE + n * 60));
    const epoch = await db.selectFrom("candle_source_identity").select("epoch").executeTakeFirstOrThrow();
    await db.insertInto("aggregation_targets").values({ instrument_id: id, timeframe: "2m", enabled: false }).execute();
    await db.insertInto("aggregation_jobs").values({ id: randomUUID(), instrument_id: id, kind: "live", status: "cancelled", idempotency_key: null,
      request_hash: "legacy-live", timeframes: ["2m"], from_unix: String(BASE - 600), to_unix: String(BASE + 60),
      effective_from_unix: String(BASE - 600), effective_to_unix: String(BASE + 120), cursor_unix: String(BASE - 240),
      checkpoint: { version: 1, accumulators: { "2m": createAccumulator("2m", BASE - 240) } }, source_epoch: epoch.epoch,
      source_generation: null, lease_token: null, lease_until: null, error: null }).execute();
    await setCollectionTarget(db, id, true);
    const w = worker(BASE + 60); for (let n = 0; n < 5; n += 1) await w.pollOnce(1);
    const job = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("status", "=", "queued").executeTakeFirstOrThrow();
    expect(liveProgress(job.checkpoint)?.floors).toMatchObject({ "2m": BASE - 240, "5m": BASE });
    const rows = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).orderBy("open_time_unix").execute();
    expect(rows.filter((row) => row.timeframe === "2m").map((row) => Number(row.open_time_unix))).toEqual([BASE - 240, BASE - 120]);
    expect(rows.filter((row) => row.timeframe === "5m")).toEqual([]);
    const head = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).where("timeframe", "=", "5m").executeTakeFirstOrThrow();
    expect(head).toMatchObject({ open_time_unix: String(BASE), real_minutes: 1, volume: "0.1" });
    expect(errors).toEqual([]);
  });

  it("background bootstrap is visibly throttled while an already-fresh instrument advances", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    const other = await instrument(); await setCollectionTarget(db, other, true);
    await seed([BASE + 60]);
    await worker(BASE + 120, () => false).pollOnce(4);
    const page = await getLiveOverview(db, {}, BASE + 120);
    expect(page.items.find((row) => row.instrumentId === id)!.timeframes.every((tf) => tf.state === "fresh")).toBe(true);
    const pending = page.items.find((row) => row.instrumentId === other)!;
    expect(pending.job).toMatchObject({ admitted: false, error: "waiting_raw_reserve_or_fresh_backpressure" });
    expect(pending.timeframes.every((tf) => tf.state === "throttled" && tf.head === null)).toBe(true);
    expect(errors).toEqual([]);
  });

  it("large checkpoint catch-up is background-admitted, pressure-paused and bounded across restart", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    await seed(Array.from({ length: 10 }, (_, n) => BASE + (n + 1) * 60));
    await worker(BASE + 660, () => false).pollOnce(4);
    let job = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(Number(job.cursor_unix)).toBe(BASE + 60);
    expect((await getLiveOverview(db, { instrumentId: id }, BASE + 660)).items[0]!.timeframes.every((tf) => tf.state === "throttled")).toBe(true);
    await worker(BASE + 660).pollOnce(1);
    job = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
    expect(Number(job.cursor_unix)).toBe(BASE + 240);
    expect(liveProgress(job.checkpoint)).toMatchObject({ phase: "catchup", admitted: true });
    for (let n = 0; n < 5; n += 1) await worker(BASE + 660).pollOnce(1);
    expect(liveProgress((await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow()).checkpoint)?.phase).toBe("fresh");
    expect(errors).toEqual([]);
  });

  it.each([false, true])("cancels obsolete live ownership with saved data when persisted raw is off/absent, without reconciliation churn (absent=%s)", async (absent) => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    await seed([BASE + 60]); await worker(BASE + 120).pollOnce(1);
    const original = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", original.id).execute()).toHaveLength(1);
    const savedHeads = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute();
    const savedHistory = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute();
    expect(savedHistory.length).toBeGreaterThan(0);
    if (absent) await db.deleteFrom("collection_targets").where("instrument_id", "=", id).execute();
    else await db.updateTable("collection_targets").set({ enabled: false }).where("instrument_id", "=", id).execute();
    await worker(BASE + 180, () => false).pollOnce(1);
    const projected = await listAggregationTargets(db, id);
    expect(projected.every((target) => !target.enabled)).toBe(true);
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", original.id).executeTakeFirstOrThrow())
      .toMatchObject({ status: "cancelled", checkpoint: original.checkpoint, lease_token: null });
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", original.id).execute()).toEqual([]);
    await worker(BASE + 180, () => false).pollOnce(1);
    expect(await listAggregationTargets(db, id)).toEqual(projected);
    expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute()).toEqual(savedHeads);
    expect(await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute()).toEqual(savedHistory);
    expect(await db.selectFrom("aggregation_jobs").select("id").where("kind", "!=", "live").execute()).toEqual([]);
    expect(await db.selectFrom("backfill_jobs").select("id").execute()).toEqual([]);
    expect(errors).toEqual([]);
  });

  it("keeps admission floors and job identity over restart/calendar rollover during incomplete bootstrap", async () => {
    const admission = Date.parse("2024-05-31T23:59:00Z") / 1000, month = bucketBounds("1M", admission).openTimeUnix;
    await seed([...Array.from({ length: 6 }, (_, n) => month + n * 60), admission - 60]);
    await setCollectionTarget(db, id, true); await worker(admission).pollOnce(1);
    const initial = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    const progress = liveProgress(initial.checkpoint)!;
    expect(progress.phase).toBe("bootstrap"); expect(Number(initial.cursor_unix)).toBe(month + 180);
    await seed([admission, admission + 60]);
    const resumed = worker(admission + 120);
    for (let n = 0; n < 6; n += 1) await resumed.pollOnce(1);
    const completed = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", initial.id).executeTakeFirstOrThrow();
    expect(liveProgress(completed.checkpoint)).toMatchObject({ phase: "fresh", floors: progress.floors });
    const heads = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).execute();
    expect(heads).toHaveLength(11);
    for (const tf of TIMEFRAMES) expect(heads.find((head) => head.timeframe === tf)?.open_time_unix).toBe(String(bucketBounds(tf, admission + 120).openTimeUnix));
    const history = await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).where("timeframe", "=", "2m").execute();
    expect(history.every((row) => Number(row.open_time_unix) >= progress.floors["2m"]!)).toBe(true);
    const finalHeads = await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute();
    await resumed.pollOnce(2);
    expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).orderBy("timeframe").execute()).toEqual(finalHeads);
    expect(errors).toEqual([]);
  });

  it("does not report a consumed current head fresh after a real late source insertion invalidated it", async () => {
    const month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([month, BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    expect((await getLiveOverview(db, { instrumentId: id }, BASE + 60)).items[0]!.timeframes.find((tf) => tf.timeframe === "1M")?.state).toBe("fresh");
    await seed([month + 60]);
    const stale = (await getLiveOverview(db, { instrumentId: id }, BASE + 60)).items[0]!.timeframes.find((tf) => tf.timeframe === "1M")!;
    expect(stale).toMatchObject({ state: "catching_up", head: { stale: true } });
    await worker(BASE + 60).pollOnce(6);
    expect((await getLiveOverview(db, { instrumentId: id }, BASE + 60)).items[0]!.timeframes.find((tf) => tf.timeframe === "1M"))
      .toMatchObject({ state: "fresh", head: { stale: false, realMinutes: 3 } });
    expect(errors).toEqual([]);
  });

  it("a real settings-lock timeout cannot prevent an already-fresh page from committing", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    const other = await instrument();
    await db.insertInto("collection_targets").values({ instrument_id: other, enabled: true }).execute(); // Persisted startup projection drift.
    const single = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000, applicationName: "aggregation-live-settings-proof" });
    const control = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000 });
    let release = () => undefined as void;
    const unlock = new Promise<void>((resolve) => { release = resolve; });
    let acquired = () => undefined as void;
    const locked = new Promise<void>((resolve) => { acquired = resolve; });
    const holding = control.transaction().execute(async (tx) => { await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx); acquired(); await unlock; });
    const w = new AggregationWorker(single, limits, () => BASE + 120, (error) => errors.push(error)); workers.push(w);
    let poll: Promise<number> | undefined;
    try {
      await Promise.race([locked, holding]); await seed([BASE + 60]);
      poll = w.pollOnce(1);
      let waiting = false;
      for (let n = 0; n < 100; n += 1) {
        const state = await sql<{ waiting: boolean }>`SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name='aggregation-live-settings-proof'
          AND wait_event_type='Lock' AND query LIKE '%716243921%') waiting`.execute(db);
        if (state.rows[0]!.waiting) { waiting = true; break; }
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      expect(waiting).toBe(true);
      const current = await db.selectFrom("aggregation_jobs").select("cursor_unix").where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
      expect(Number(current.cursor_unix)).toBe(BASE + 120); // Commit precedes settings timeout, not merely eventual progress after release.
      await expect(poll).resolves.toBe(1);
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ message: "Aggregation live reconciliation failed", cause: { code: "57014" } });
    } finally {
      release(); await holding; await poll; await w.stop(); await Promise.all([single.destroy(), control.destroy()]);
    }
  }, 15_000);

  it("an active legacy subset loses ownership on all11 expansion and only its own period inherits the checkpoint", async () => {
    await seed([-4, -3, -2, -1, 0].map((n) => BASE + n * 60));
    await db.insertInto("collection_targets").values({ instrument_id: id, enabled: true }).execute();
    await db.insertInto("aggregation_targets").values({ instrument_id: id, timeframe: "2m", enabled: true }).execute();
    const epoch = await db.selectFrom("candle_source_identity").select("epoch").executeTakeFirstOrThrow();
    const previousId = randomUUID(), checkpoint = { version: 1, accumulators: { "2m": createAccumulator("2m", BASE - 120) } };
    const values = { instrument_id: id, timeframe: "2m", open: "10", high: "12", low: "9", close: "11", quote_turnover: "2.2",
      expected_minutes: 2, quality: {}, provenance: { source: "canonical_closed_1m", sourceEpoch: epoch.epoch, sourceThroughUnix: BASE - 120 } };
    await db.insertInto("aggregated_candles").values({ ...values, open_time_unix: String(BASE - 240), end_time_unix: String(BASE - 120),
      volume: "0.2", real_minutes: 2, data_through_unix: String(BASE - 120), max_minute_unix: String(BASE - 180) }).execute();
    await db.insertInto("aggregation_jobs").values({ id: previousId, instrument_id: id, kind: "live", status: "queued", idempotency_key: null,
      request_hash: "active-legacy", timeframes: ["2m"], from_unix: String(BASE - 240), to_unix: String(BASE + 60),
      effective_from_unix: String(BASE - 240), effective_to_unix: String(BASE + 120), cursor_unix: String(BASE - 120), checkpoint,
      source_epoch: epoch.epoch, source_generation: null, lease_token: null, lease_until: null, error: null }).execute();
    const fence = await db.insertInto("aggregation_fences").values({ job_id: previousId, instrument_id: id, from_unix: String(BASE - 240), to_unix: String(BASE - 120) }).returning("generation").executeTakeFirstOrThrow();
    await db.updateTable("aggregation_jobs").set({ source_generation: fence.generation }).where("id", "=", previousId).execute();
    const active = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", previousId).executeTakeFirstOrThrow();
    const oldFailedId = randomUUID();
    await db.insertInto("aggregation_jobs").values({ ...active, id: oldFailedId, status: "failed", request_hash: "older-legacy-intent", error: "older failure",
      source_generation: null, updated_at: new Date(BASE * 1000) }).execute();
    let invalidated = false;
    await worker(BASE + 60, () => true, async (job) => {
      if (job.id === previousId) { await reconcileCollectionTargets(db); invalidated = true; }
    }).pollOnce(1);
    expect(invalidated).toBe(true);
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", previousId).executeTakeFirstOrThrow())
      .toMatchObject({ status: "cancelled", checkpoint, cursor_unix: String(BASE - 120), lease_token: null });
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", previousId).execute()).toEqual([]);
    const replacement = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("status", "=", "queued").executeTakeFirstOrThrow();
    expect(replacement.timeframes).toHaveLength(11);
    expect(liveProgress(replacement.checkpoint)?.floors).toEqual({ "2m": BASE - 120 }); // New periods remain unpinned until real admission.
    expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).execute()).toEqual([]);
    await worker(BASE + 60).pollOnce(1);
    expect(liveProgress((await db.selectFrom("aggregation_jobs").select("checkpoint").where("id", "=", replacement.id).executeTakeFirstOrThrow()).checkpoint)?.floors)
      .toMatchObject({ "2m": BASE - 120, "5m": BASE });
    expect(await db.selectFrom("aggregation_jobs").select("error").where("id", "=", oldFailedId).executeTakeFirstOrThrow()).toEqual({ error: "older failure" });
    expect(errors).toEqual([]);
  });

  it("bounds a failed owner's retries by intent generation and recovers on explicit raw off/on without erasing evidence", async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    await seed([BASE + 60]);
    const failure = new Error("transient live page failure");
    await worker(BASE + 120, () => true, () => Promise.reject(failure)).pollOnce(1);
    const failed = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(failed).toMatchObject({ status: "failed", error: failure.message });
    const idle = worker(BASE + 120); for (let n = 0; n < 3; n += 1) await idle.pollOnce(1);
    expect(await db.selectFrom("aggregation_jobs").select("id").where("instrument_id", "=", id).where("kind", "=", "live").execute()).toHaveLength(1);
    await setCollectionTarget(db, id, false); await setCollectionTarget(db, id, true);
    await worker(BASE + 120).pollOnce(3);
    const recovered = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").where("status", "=", "queued").executeTakeFirstOrThrow();
    expect(recovered.id).not.toBe(failed.id); expect(liveProgress(recovered.checkpoint)?.phase).toBe("fresh");
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", failed.id).executeTakeFirstOrThrow()).toEqual(failed);
    expect(await db.selectFrom("aggregated_candles").select(["real_minutes", "volume"]).where("instrument_id", "=", id).where("timeframe", "=", "2m").execute())
      .toEqual([{ real_minutes: 2, volume: "0.2" }]);
    expect(errors).toEqual([failure]);
  });

  const recoverable = async () => {
    await seed([BASE]); await setCollectionTarget(db, id, true); await worker(BASE + 60).pollOnce(1);
    await seed([BASE + 60]);
    const failure = new Error("corrected technical live failure");
    await worker(BASE + 120, () => true, () => Promise.reject(failure)).pollOnce(1);
    const failed = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(failed.status).toBe("failed");
    return { failed, failure, input: { instrumentId: id, expectedFailedJobId: failed.id, expectedIntentGeneration: failed.request_hash.slice("live-intent:".length) } };
  };
  const recoverySnapshot = () => Promise.all(([
    "collection_targets", "aggregation_targets", "aggregation_jobs", "aggregation_fences", "aggregation_heads", "aggregated_candles",
  ] as const).map((table) => db.selectFrom(table).selectAll().where("instrument_id", "in", ids).execute()));

  it("recreates a previously failed live owner after restart without toggling raw collection", async () => {
    const { failed, failure } = await recoverable();
    await sql`UPDATE aggregation_jobs SET updated_at=now()-interval '2 days', not_before=now()-interval '1 day'
      WHERE id=${failed.id}`.execute(db);
    const raw = await db.selectFrom("collection_targets").selectAll().where("instrument_id", "=", id).executeTakeFirstOrThrow();
    await Promise.all([worker(BASE + 120).pollOnce(3), worker(BASE + 120).pollOnce(3)]);
    const jobs = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").execute();
    const active = jobs.filter((job) => job.status === "queued" || job.status === "running");
    expect(active).toHaveLength(1);
    expect(active[0]!.id).not.toBe(failed.id);
    expect(jobs.find((job) => job.id === failed.id)).toMatchObject({ status: "failed", error: failure.message });
    expect(await db.selectFrom("collection_targets").selectAll().where("instrument_id", "=", id).executeTakeFirstOrThrow()).toEqual(raw);
    expect(await db.selectFrom("aggregated_candles").select(["real_minutes", "volume"]).where("instrument_id", "=", id)
      .where("timeframe", "=", "2m").where("open_time_unix", "=", String(BASE)).execute()).toEqual([{ real_minutes: 2, volume: "0.2" }]);
    expect(errors).toEqual([failure]);
  });

  it("bounds recurring failures, observes cooldown and stops retrying after raw disable", async () => {
    const { failed, failure } = await recoverable();
    const jobs = () => db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").execute();
    const age = (jobId: string, minutes: number) => sql`UPDATE aggregation_jobs SET updated_at=now()-${minutes}*interval '1 minute',
      not_before=now()-interval '1 minute' WHERE id=${jobId}`.execute(db);
    await age(failed.id, 10);
    const fail = () => worker(BASE + 120, () => true, () => Promise.reject(failure)).pollOnce(1);
    await fail();
    const retry = (await jobs()).find((job) => job.id !== failed.id)!;
    expect(retry.status).toBe("failed");
    await worker(BASE + 120).pollOnce(1);
    expect(await jobs()).toContainEqual(retry);
    await age(retry.id, 2);
    await fail();
    expect(errors).toEqual([failure, failure, failure]);
    expect(await jobs()).toHaveLength(2);
    await age(retry.id, 1);
    await setCollectionTarget(db, id, false);
    await worker(BASE + 120).pollOnce(3);
    expect((await jobs()).map((job) => job.status)).toEqual(["failed", "failed"]);
  });

  it("authorizes exactly one concurrent addressed recovery and preserves raw/failure evidence through a new live owner", async () => {
    const { failed, input } = await recoverable();
    const before = await recoverySnapshot();
    const results = await Promise.allSettled([recoverFailedLiveJob(db, input), recoverFailedLiveJob(db, input)]);
    const granted = results.find((result) => result.status === "fulfilled");
    if (granted?.status !== "fulfilled") throw new Error("No recovery grant");
    expect(results.filter((result) => result.status === "fulfilled")).toHaveLength(1);
    expect(results.find((result) => result.status === "rejected")).toMatchObject({ reason: { code: "recovery_stale" } });
    expect(granted.value).toMatchObject({ outcome: "authorized", failedJobId: failed.id, oldGeneration: input.expectedIntentGeneration });
    expect(BigInt(granted.value.newGeneration)).toBeGreaterThan(BigInt(input.expectedIntentGeneration));
    const after = await recoverySnapshot();
    expect(after[0]).toEqual(before[0]); expect(after.slice(2)).toEqual(before.slice(2));
    const targets = await listAggregationTargets(db, id);
    expect(targets).toHaveLength(11); expect(targets.every((target) => target.enabled && target.revision === granted.value.newGeneration)).toBe(true);
    await expect(recoverFailedLiveJob(db, input)).rejects.toMatchObject({ code: "recovery_stale" });
    expect(await recoverySnapshot()).toEqual(after);
    await worker(BASE + 120).pollOnce(3);
    const replacement = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").where("status", "=", "queued").executeTakeFirstOrThrow();
    expect(replacement.id).not.toBe(failed.id); expect(replacement.request_hash).toBe(`live-intent:${granted.value.newGeneration}`);
    const oldProgress = liveProgress(failed.checkpoint)!;
    expect(liveProgress(replacement.checkpoint)).toMatchObject({ phase: "fresh", floors: Object.fromEntries(TIMEFRAMES.map((tf) =>
      [tf, Math.max(oldProgress.floors[tf]!, bucketBounds(tf, Number(failed.cursor_unix)).openTimeUnix)])) });
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", failed.id).executeTakeFirstOrThrow()).toEqual(failed);
    expect((await recoverySnapshot())[0]).toEqual(before[0]);
    expect(await db.selectFrom("aggregated_candles").select(["real_minutes", "volume"]).where("instrument_id", "=", id)
      .where("timeframe", "=", "2m").where("open_time_unix", "=", String(BASE)).execute()).toEqual([{ real_minutes: 2, volume: "0.2" }]);
    await seed([BASE + 120]);
    await worker(BASE + 180, () => true, () => Promise.reject(new Error("new attempt also failed"))).pollOnce(1);
    for (let n = 0; n < 3; n++) await worker(BASE + 180).pollOnce(1);
    const terminal = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").execute();
    expect(terminal).toHaveLength(2);
    expect(terminal.find((job) => job.id === replacement.id)).toMatchObject({ status: "failed", request_hash: `live-intent:${granted.value.newGeneration}` });
    expect(terminal.find((job) => job.id === failed.id)).toEqual(failed);
  });

  it.each(["job", "instrument", "kind", "status", "generation", "raw", "missing_tf", "disabled_tf", "queued", "running", "epoch", "checkpoint", "missing_live", "live_checkpoint", "accumulator", "lease", "fence"] as const)(
    "rejects addressed recovery without writes for incompatible %s", async (reason) => {
      const { failed, input } = await recoverable();
      if (reason === "job") input.expectedFailedJobId = randomUUID();
      if (reason === "instrument") input.instrumentId = await instrument();
      if (reason === "kind") await db.updateTable("aggregation_jobs").set({ kind: "history" }).where("id", "=", failed.id).execute();
      if (reason === "status") await db.updateTable("aggregation_jobs").set({ status: "cancelled" }).where("id", "=", failed.id).execute();
      if (reason === "generation") input.expectedIntentGeneration = (BigInt(input.expectedIntentGeneration) + 1n).toString();
      if (reason === "raw") await db.updateTable("collection_targets").set({ enabled: false }).where("instrument_id", "=", id).execute();
      if (reason === "missing_tf") await db.deleteFrom("aggregation_targets").where("instrument_id", "=", id).where("timeframe", "=", "2m").execute();
      if (reason === "disabled_tf") await db.updateTable("aggregation_targets").set({ enabled: false }).where("instrument_id", "=", id).where("timeframe", "=", "2m").execute();
      if (reason === "queued" || reason === "running") await db.insertInto("aggregation_jobs").values({ ...failed, id: randomUUID(), status: reason }).execute();
      if (reason === "epoch") await db.updateTable("aggregation_jobs").set({ source_epoch: randomUUID() }).where("id", "=", failed.id).execute();
      if (reason === "checkpoint") await db.updateTable("aggregation_jobs").set({ checkpoint: { version: 2, accumulators: {} } }).where("id", "=", failed.id).execute();
      if (reason === "missing_live") await db.updateTable("aggregation_jobs").set({ checkpoint: { version: 1, accumulators: {} } }).where("id", "=", failed.id).execute();
      if (reason === "live_checkpoint") await db.updateTable("aggregation_jobs").set({ checkpoint: { version: 1, accumulators: {}, live: { version: 2 } } }).where("id", "=", failed.id).execute();
      if (reason === "accumulator") await db.updateTable("aggregation_jobs").set({ checkpoint: { version: 1, accumulators: { "2m": { timeframe: "2m" } } } }).where("id", "=", failed.id).execute();
      if (reason === "lease") await db.updateTable("aggregation_jobs").set({ lease_token: randomUUID(), lease_until: new Date() }).where("id", "=", failed.id).execute();
      if (reason === "fence") await db.insertInto("aggregation_fences").values({ job_id: failed.id, instrument_id: id, from_unix: String(BASE), to_unix: String(BASE + 120) }).execute();
      const before = await recoverySnapshot();
      await expect(recoverFailedLiveJob(db, input)).rejects.toMatchObject({ statusCode: 409 });
      expect(await recoverySnapshot()).toEqual(before);
    });

  it("rolls back a recovery grant unless UPDATE returns exactly eleven enabled target permissions", async () => {
    const { input } = await recoverable(), before = await recoverySnapshot();
    await sql`CREATE FUNCTION reject_recovery_target() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN
      IF NEW.timeframe='2m' THEN RETURN NULL; END IF; RETURN NEW; END$$`.execute(db);
    await sql`CREATE TRIGGER reject_recovery_target BEFORE UPDATE ON aggregation_targets FOR EACH ROW EXECUTE FUNCTION reject_recovery_target()`.execute(db);
    try {
      await expect(recoverFailedLiveJob(db, input)).rejects.toMatchObject({ code: "recovery_projection_changed" });
      expect(await recoverySnapshot()).toEqual(before);
      let outerRejection: unknown;
      await db.transaction().execute(async (tx) => {
        // Catch inside the caller and COMMIT deliberately: a JS rejection must
        // never leave ten granted targets behind in a borrowed transaction.
        try { await recoverFailedLiveJob(tx, input); } catch (error) { outerRejection = error; }
      });
      expect(await recoverySnapshot()).toEqual(before);
      expect(outerRejection).toMatchObject({ code: "recovery_requires_own_transaction", statusCode: 409 });
    } finally {
      await sql`DROP TRIGGER reject_recovery_target ON aggregation_targets`.execute(db);
      await sql`DROP FUNCTION reject_recovery_target()`.execute(db);
    }
  });

  it.each(["older", "newer", "tied"] as const)("matches the ordinary terminal predecessor exactly with another %s record", async (order) => {
    const { failed, input } = await recoverable();
    await db.insertInto("aggregation_jobs").values({ ...failed, id: randomUUID(), status: "cancelled",
      updated_at: new Date(failed.updated_at.getTime() + (order === "older" ? -1000 : order === "newer" ? 1000 : 0)) }).execute();
    const before = await recoverySnapshot();
    if (order === "older") expect((await recoverFailedLiveJob(db, input)).outcome).toBe("authorized");
    else {
      await expect(recoverFailedLiveJob(db, input)).rejects.toMatchObject({ code: "recovery_predecessor_changed" });
      expect(await recoverySnapshot()).toEqual(before);
    }
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", failed.id).executeTakeFirstOrThrow()).toEqual(failed);
  });

  it("serializes addressed recovery behind an actual raw setter without a raw-row/fence lock inversion", async () => {
    const { failed, input } = await recoverable();
    const control = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000 });
    const waiter = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000, applicationName: "managed-live-recovery-waiter" });
    let release = () => undefined as void, acquired = () => undefined as void, pid = 0;
    const unlocked = new Promise<void>((resolve) => { release = resolve; }), locked = new Promise<void>((resolve) => { acquired = resolve; });
    const setting = control.transaction().execute(async (tx) => {
      await setCollectionTargets(tx, [id], false);
      pid = (await sql<{ pid: number }>`SELECT pg_backend_pid() pid`.execute(tx)).rows[0]!.pid;
      acquired(); await unlocked;
    });
    let recovering: Promise<unknown> | undefined;
    try {
      await Promise.race([locked, setting]);
      recovering = recoverFailedLiveJob(waiter, input).then((value) => ({ value }), (error: unknown) => ({ error }));
      await expect.poll(async () => (await sql<{ waiting: boolean }>`SELECT EXISTS(SELECT 1 FROM pg_stat_activity
        WHERE application_name='managed-live-recovery-waiter' AND ${pid}=ANY(pg_blocking_pids(pid))) waiting`.execute(db)).rows[0]!.waiting,
      { timeout: 2000, interval: 20 }).toBe(true);
      release(); await setting;
      expect(await recovering).toMatchObject({ error: { code: "recovery_stale" } });
      expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", failed.id).executeTakeFirstOrThrow()).toEqual(failed);
      expect((await listAggregationTargets(db, id)).every((target) => !target.enabled)).toBe(true);
    } finally { release(); await setting; await recovering; await Promise.all([control.destroy(), waiter.destroy()]); }
  }, 15_000);

  it("consumes an already-admitted capacity-filling reservation while refusing another new job", async () => {
    const month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([...Array.from({ length: 6 }, (_, n) => month + n * 60), BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    const before = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(liveProgress(before.checkpoint)?.admitted).toBe(true);
    const budget = await aggregationBudget(db, limits), full = { ...limits, maxDatabaseBytes: Number(budget.bytes) + Number(budget.reserved) + limits.rawReserveBytes };
    await expect(createAggregationJob(db, { instrumentId: id, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, full))
      .rejects.toMatchObject({ code: "aggregation_capacity" });
    const w = new AggregationWorker(db, full, () => BASE + 60, (error) => errors.push(error)); workers.push(w);
    await w.pollOnce(1);
    const after = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", before.id).executeTakeFirstOrThrow();
    expect(Number(after.cursor_unix)).toBeGreaterThan(Number(before.cursor_unix));
    const paused = new AggregationWorker(db, full, () => BASE + 60, (error) => errors.push(error), { canRunHistory: () => false }); workers.push(paused);
    await paused.pollOnce(1);
    expect((await db.selectFrom("aggregation_jobs").select("cursor_unix").where("id", "=", before.id).executeTakeFirstOrThrow()).cursor_unix).toBe(after.cursor_unix);
    expect(errors).toEqual([]);
  });

  it("pins never-started periods only at first actual admission after a calendar boundary", async () => {
    const admission = Date.parse("2024-05-31T23:59:00Z") / 1000, later = admission + 120;
    await seed([admission - 60, admission + 60]); await setCollectionTarget(db, id, true);
    const denied = new AggregationWorker(db, { ...limits, maxPendingJobs: 0 }, () => admission, (error) => errors.push(error)); workers.push(denied);
    await denied.pollOnce(1);
    const pending = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(liveProgress(pending.checkpoint)?.floors).toEqual({});
    expect(await db.selectFrom("aggregation_heads").selectAll().where("instrument_id", "=", id).execute()).toEqual([]);
    await worker(later).pollOnce(2);
    const started = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", pending.id).executeTakeFirstOrThrow();
    const progress = liveProgress(started.checkpoint)!;
    for (const tf of TIMEFRAMES) expect(progress.floors[tf]).toBe(bucketBounds(tf, later).openTimeUnix);
    expect(await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).where("timeframe", "=", "2m").execute()).toEqual([]);
    expect(errors).toEqual([]);
  });

  it("yields an admitted heavy reservation to later raw work while healthy fresh live still advances, then resumes the same checkpoint", async () => {
    const freshId = await instrument(), rawId = await instrument(), healthy = () => true;
    await setCollectionTarget(db, freshId, true);
    await insertCandles(db, freshId, [{ openTime: new Date(BASE * 1000), open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.1" }]);
    await worker(BASE + 60, healthy).pollOnce(1);
    const fresh = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", freshId).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(liveProgress(fresh.checkpoint)?.phase).toBe("fresh");

    const month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([...Array.from({ length: 6 }, (_, n) => month + n * 60), BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60, healthy).pollOnce(1);
    const admitted = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(liveProgress(admitted.checkpoint)).toMatchObject({ phase: "bootstrap", admitted: true });
    const before = await aggregationBudget(db, limits), derivedHold = Number(before.reserved);
    const fixedFloor = 8 * 1024 ** 2, margin = 64 * 1024;
    const local = { ...limits, rawReserveBytes: fixedFloor, maxDatabaseBytes: Number(before.bytes) + derivedHold + fixedFloor + margin };
    const rawMinutes = Math.ceil((derivedHold + fixedFloor / 2 + margin - 4096) / limits.estimatedBytesPerMinute);
    const rawHold = rawMinutes * limits.estimatedBytesPerMinute + 4096;
    const rawJob = await requestBackfill(db, { instrumentId: rawId, fromTs: new Date(BASE * 1000),
      toTs: new Date((BASE + (rawMinutes - 1) * 60) * 1000), requestedBy: "late-raw-priority" },
    { ...DEFAULT_BACKFILL_ADMISSION_LIMITS, maxDatabaseBytes: local.maxDatabaseBytes });
    expect(await db.selectFrom("backfill_jobs").select("status").where("id", "=", rawJob).executeTakeFirstOrThrow()).toEqual({ status: "queued" });

    await insertCandles(db, freshId, [{ openTime: new Date((BASE + 60) * 1000), open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.1" }]);
    const w = new AggregationWorker(db, local, () => BASE + 120, (error) => errors.push(error), { canRunHistory: healthy }); workers.push(w);
    await w.pollOnce(2);
    const paused = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", admitted.id).executeTakeFirstOrThrow();
    expect(paused.cursor_unix).toBe(admitted.cursor_unix);
    expect(paused.checkpoint).toEqual(admitted.checkpoint);
    expect(healthy()).toBe(true);
    expect(await db.selectFrom("aggregation_jobs").select("cursor_unix").where("id", "=", fresh.id).executeTakeFirstOrThrow()).toEqual({ cursor_unix: String(BASE + 120) });
    expect(await db.selectFrom("aggregated_candles").select(["real_minutes", "volume"]).where("instrument_id", "=", freshId).where("timeframe", "=", "2m").execute())
      .toEqual([{ real_minutes: 2, volume: "0.2" }]);
    const held = await aggregationBudget(db, local);
    expect(Number(held.rawReserved)).toBe(rawHold);
    expect(Number(held.derivedReserved)).toBe(derivedHold);
    expect(Number(held.reserved)).toBe(rawHold + derivedHold);
    expect(Number(held.bytes) + rawHold + fixedFloor).toBeGreaterThan(local.maxDatabaseBytes);
    await expect(createAggregationJob(db, { instrumentId: rawId, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, local))
      .rejects.toMatchObject({ code: "aggregation_capacity" });

    await cancelBackfillRequest(db, rawJob, "late-raw-priority");
    expect(Number((await aggregationBudget(db, local)).rawReserved)).toBe(rawHold); // cancel_requested still owns its raw hold.
    await w.pollOnce(1);
    expect((await db.selectFrom("aggregation_jobs").select("checkpoint").where("id", "=", admitted.id).executeTakeFirstOrThrow()).checkpoint).toEqual(admitted.checkpoint);
    const noExchange = new Proxy({} as BybitClient, { get() { throw new Error("Cancelled raw work must not access the exchange"); } });
    expect(await runBackfillJobOnce({ db, client: noExchange })).toBe(true);
    expect(await db.selectFrom("backfill_jobs").select("status").where("id", "=", rawJob).executeTakeFirstOrThrow()).toEqual({ status: "cancelled" });
    expect(Number((await aggregationBudget(db, local)).rawReserved)).toBe(0);
    await w.pollOnce(1);
    const resumed = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", admitted.id).executeTakeFirstOrThrow();
    expect(Number(resumed.cursor_unix)).toBeGreaterThan(Number(admitted.cursor_unix));
    expect(liveProgress(resumed.checkpoint)?.floors).toEqual(liveProgress(admitted.checkpoint)?.floors);
    await w.pollOnce(2);
    expect(await db.selectFrom("aggregation_heads").select(["real_minutes", "volume"]).where("instrument_id", "=", id).where("timeframe", "=", "1M").executeTakeFirstOrThrow())
      .toEqual({ real_minutes: 7, volume: "0.7" });
    expect(await db.selectFrom("aggregation_jobs").select("id").where("instrument_id", "=", id).where("kind", "=", "live").execute()).toEqual([{ id: admitted.id }]);
    expect(errors).toEqual([]);
  });

  it("never consumes a newer heavy raw range beyond its accounted goal before renewing admission", async () => {
    const month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([...Array.from({ length: 6 }, (_, n) => month + n * 60), BASE]); await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    const before = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    const goal = liveProgress(before.checkpoint)!.goalUnix, floors = liveProgress(before.checkpoint)!.floors;
    await seed([BASE + 60, BASE + 120, BASE + 180]); await worker(BASE + 240).pollOnce(2);
    const bounded = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", before.id).executeTakeFirstOrThrow();
    expect(Number(bounded.cursor_unix)).toBe(goal);
    expect(liveProgress(bounded.checkpoint)).toMatchObject({ goalUnix: goal, phase: "catchup", admitted: false, floors });
    const denied = new AggregationWorker(db, { ...limits, maxPendingJobs: 0 }, () => BASE + 240, (error) => errors.push(error)); workers.push(denied);
    await denied.pollOnce(1);
    expect((await db.selectFrom("aggregation_jobs").select("cursor_unix").where("id", "=", before.id).executeTakeFirstOrThrow()).cursor_unix).toBe(String(goal));
    await worker(BASE + 240).pollOnce(2);
    const renewed = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", before.id).executeTakeFirstOrThrow();
    expect(liveProgress(renewed.checkpoint)).toMatchObject({ goalUnix: BASE + 240, phase: "fresh", admitted: false, floors });
    expect(errors).toEqual([]);
  });

  it("does not create orphan live jobs past the bounded 128-instrument reconciliation page", async () => {
    const more = await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" }, Array.from({ length: 129 }, (_, n) => `ORPHAN${randomUUID().replaceAll("-", "")}${n}USDT`));
    ids.push(...more.map((row) => row.id));
    await db.insertInto("aggregation_targets").values(more.map((row) => ({ instrument_id: row.id, timeframe: "2m", enabled: true }))).execute();
    await worker(BASE + 60, () => false).pollOnce(1);
    expect((await listAggregationTargets(db)).some((target) => target.enabled)).toBe(true); // Last orphan is genuinely outside this reconciliation page.
    expect(await db.selectFrom("aggregation_jobs").select("id").execute()).toEqual([]);
    expect(await db.selectFrom("collection_targets").selectAll().execute()).toEqual([]);
    expect(errors).toEqual([]);
  });

  it("an unreconciled raw-off queued intent cannot acquire a live reservation", async () => {
    const more = await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" }, Array.from({ length: 129 }, (_, n) => `OFFRESERVE${randomUUID().replaceAll("-", "")}${n}USDT`));
    ids.push(...more.map((row) => row.id));
    await db.insertInto("aggregation_targets").values(more.map((row) => ({ instrument_id: row.id, timeframe: "2m", enabled: true }))).execute();
    const last = Math.max(...more.map((row) => row.id)), epoch = await db.selectFrom("candle_source_identity").select("epoch").executeTakeFirstOrThrow();
    const job = await db.insertInto("aggregation_jobs").values({ id: randomUUID(), instrument_id: last, kind: "live", status: "queued", request_hash: "old-off-intent",
      timeframes: ["2m"], from_unix: String(BASE), to_unix: String(BASE + 60), effective_from_unix: String(BASE), effective_to_unix: String(BASE + 120),
      cursor_unix: String(BASE), checkpoint: { version: 1, accumulators: {}, live: { version: 1, floors: {}, goalUnix: 0, phase: "bootstrap", admitted: false, started: false } },
      source_epoch: epoch.epoch, source_generation: null, idempotency_key: null, lease_token: null, lease_until: null, error: null }).returning("id").executeTakeFirstOrThrow();
    await worker(BASE + 60).pollOnce(1);
    const saved = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
    expect(saved.status).toBe("queued"); expect(liveProgress(saved.checkpoint)?.admitted).toBe(false);
    expect(Number((await aggregationBudget(db, limits)).pending)).toBe(0);
    expect(errors).toEqual([]);
  });

  it("bulk raw-off locks fences in instrument order while an unrelated canonical insert completes", async () => {
    const a = id, b = await instrument();
    await setCollectionTargets(db, [a, b], true);
    const epoch = await db.selectFrom("candle_source_identity").select("epoch").executeTakeFirstOrThrow();
    const jobB = "00000000-0000-4000-8000-000000000001", jobA = "00000000-0000-4000-8000-000000000002";
    await db.insertInto("aggregation_jobs").values([[b, jobB], [a, jobA]].map(([instrumentId, jobId]) => ({ id: String(jobId), instrument_id: Number(instrumentId),
      kind: "live" as const, status: "queued" as const, request_hash: "fence-order-fixture", timeframes: ["2m"], idempotency_key: null,
      from_unix: String(BASE), to_unix: String(BASE + 120), effective_from_unix: String(BASE), effective_to_unix: String(BASE + 120), cursor_unix: String(BASE),
      checkpoint: { version: 1, accumulators: {} }, source_epoch: epoch.epoch, source_generation: null, lease_token: null, lease_until: null, error: null }))).execute();
    await db.insertInto("aggregation_fences").values([{ job_id: jobB, instrument_id: b, from_unix: String(BASE), to_unix: String(BASE + 120) },
      { job_id: jobA, instrument_id: a, from_unix: String(BASE), to_unix: String(BASE + 120) }]).execute(); // B precedes A in heap and UUID order, A<B by instrument.
    const control = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000 }), toggle = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000, applicationName: "live-fence-order-toggle" });
    let release = () => undefined as void, acquired = () => undefined as void, controlPid = 0;
    const unlock = new Promise<void>((resolve) => { release = resolve; }), locked = new Promise<void>((resolve) => { acquired = resolve; });
    const holding = control.transaction().execute(async (tx) => {
      controlPid = (await sql<{ pid: number }>`SELECT pg_backend_pid() pid`.execute(tx)).rows[0]!.pid;
      await tx.selectFrom("aggregation_fences").select("job_id").where("job_id", "=", jobA).forUpdate().executeTakeFirstOrThrow();
      acquired(); await unlock;
    });
    let disabling: Promise<number> | undefined, writing: ReturnType<typeof insertCandles> | undefined;
    try {
      await Promise.race([locked, holding]); disabling = setCollectionTargets(toggle, [b, a], false);
      await expect.poll(async () => (await sql<{ waiting: boolean }>`SELECT EXISTS(SELECT 1 FROM pg_stat_activity
        WHERE application_name='live-fence-order-toggle' AND ${controlPid}=ANY(pg_blocking_pids(pid))) waiting`.execute(db)).rows[0]!.waiting,
      { timeout: 2000, interval: 20 }).toBe(true);
      let written = false;
      writing = insertCandles(db, b, [{ openTime: new Date(BASE * 1000), open: "10", high: "12", low: "9", close: "11", volume: "0.1", quoteTurnover: "1.1" }]);
      void writing.then(() => { written = true; }, () => undefined); // Original promise is awaited in finally; do not create an unhandled derived rejection.
      await expect.poll(() => written, { timeout: 1000, interval: 20 }).toBe(true);
      expect(await db.selectFrom("candles").select("instrument_id").where("instrument_id", "=", b).execute()).toHaveLength(1);
    } finally {
      release(); await holding; await disabling; await writing; await Promise.all([control.destroy(), toggle.destroy()]);
    }
    expect(await db.selectFrom("collection_targets").select("enabled").where("instrument_id", "in", [a, b]).execute()).toEqual([{ enabled: false }, { enabled: false }]);
    expect(await db.selectFrom("aggregation_fences").select("job_id").where("job_id", "in", [jobA, jobB]).execute()).toEqual([]);
    expect(await db.selectFrom("candle_insert_heads").select("revision").where("instrument_id", "=", b).executeTakeFirstOrThrow()).toEqual({ revision: "1" });
  }, 15_000);

  it("leaves warmup queued while the shared history owner is busy and still advances live catch-up", async () => {
    await seed(Array.from({ length: 10 }, (_, n) => BASE + n * 60));
    await setCollectionTarget(db, id, true);
    await worker(BASE + 600).pollOnce(1);
    const job = await createAggregationJob(db, { instrumentId: id, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120,
      idempotencyKey: `live-warmup:window:${randomUUID()}` }, limits);
    const owner = new HistoryOwner({ epoch: () => Promise.resolve("1"), rotate: () => Promise.resolve("2"),
      tryLock: () => Promise.resolve(() => Promise.resolve()), sync: () => Promise.resolve(true),
      reserve: () => Promise.resolve(true), release: () => Promise.resolve(true) });
    const lane = new AggregationWorker(db, limits, () => BASE + 600, e => errors.push(e), { catchupOnly: true }, undefined, owner);
    workers.push(lane);
    const saved = () => db.selectFrom("aggregation_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
    const cursor = async () => Number((await db.selectFrom("aggregation_jobs").select("cursor_unix").where("kind", "=", "live").executeTakeFirstOrThrow()).cursor_unix);
    const before = await saved(), start = await cursor();
    const attempts = vi.spyOn(owner, "runPage");
    expect(await owner.runPage(1, async () => {
      expect(await lane.pollOnce(1)).toBe(1);
      expect(await cursor()).toBeGreaterThan(start);
      expect(attempts).toHaveBeenCalledTimes(1); // Only the page holding the owner.
      expect(await saved()).toEqual(before);
    })).toBe(true);
    await lane.pollOnce(2);
    expect((await saved()).status).toBe("done");
    expect(attempts).toHaveBeenCalledTimes(2);
    attempts.mockRestore();
    expect(errors).toEqual([]);
  });

  it("shares the last history page across warmup workers and returns it after publication", async () => {
    const bytes = aggregationPageBudget(limits.pageSize, 1).estimatedBytes;
    const memory = new HistoryPageMemory(() => (512 << 20) + bytes);
    for (const instrumentId of [id, await instrument()]) {
      await setCollectionTarget(db, instrumentId, true);
      await createAggregationJob(db, { instrumentId, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120,
        idempotencyKey: `live-warmup:window:${randomUUID()}` }, limits);
    }
    let reads = 0;
    const second = new AggregationWorker(db, limits, () => BASE + 120, e => errors.push(e), {
      catchupOnly: true, afterRead: () => { reads++; return Promise.resolve(); },
    }, memory);
    const first = new AggregationWorker(db, limits, () => BASE + 120, e => errors.push(e), {
      catchupOnly: true, afterRead: async () => { await second.pollOnce(1); },
    }, memory);
    workers.push(first, second);
    await first.pollOnce(1);
    expect(reads).toBe(0);
    const waiting = await db.updateTable("aggregation_jobs").set({ not_before: new Date(0) })
      .where("error", "=", "waiting_history_memory").returning("id").execute();
    expect(waiting).toHaveLength(1);
    await second.pollOnce(1);
    expect(reads).toBe(1);
    expect(await db.selectFrom("aggregation_jobs").select("id").where("status", "=", "done").execute()).toHaveLength(2);
    expect(errors).toEqual([]);
  });

  it.each([false, true])("retries timed-out window work in place unless disabled (disable=%s)", async (disable) => {
    await seed([BASE, BASE + 60]);
    await setCollectionTarget(db, id, true);
    const request = { instrumentId: id, timeframes: ["2m" as const], fromUnix: BASE, toUnix: BASE + 120,
      idempotencyKey: `live-warmup:window:${randomUUID()}` };
    const job = await createAggregationJob(db, request, limits);
    const failure = Object.assign(new Error("canceling statement due to statement timeout"), { code: "57014" });
    let attempts = 0;
    const lane = new AggregationWorker(db, limits, () => BASE + 120, error => errors.push(error), {
      catchupOnly: true, afterRead: () => ++attempts === 1 ? Promise.reject(failure) : Promise.resolve(),
    });
    workers.push(lane);
    expect(await lane.pollOnce(3)).toBe(1);
    const saved = () => db.selectFrom("aggregation_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
    const retry = await saved();
    expect(retry).toMatchObject({ status: "queued", error: failure.message, lease_token: null, cursor_unix: String(BASE) });
    expect(retry.not_before.getTime() - retry.updated_at.getTime()).toBe(30_000);
    expect((await createAggregationJob(db, request, limits)).id).toBe(job.id);
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", job.id).execute()).toHaveLength(1);
    if (disable) await setCollectionTarget(db, id, false);
    await db.updateTable("aggregation_jobs").set({ not_before: new Date(0) }).where("id", "=", job.id).execute();
    await lane.pollOnce(1);
    expect((await saved()).status).toBe(disable ? "cancelled" : "done");
    expect(attempts).toBe(disable ? 1 : 2);
    expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "=", job.id).execute()).toEqual([]);
    expect(await db.selectFrom("aggregated_candles").select("real_minutes").where("instrument_id", "=", id).execute())
      .toEqual(disable ? [] : [{ real_minutes: 2 }]);
    expect(errors).toEqual([failure]);
  });

  it("stops automatic window work on disable without cancelling manual history", async () => {
    const request = { instrumentId: id, timeframes: ["15m" as const], fromUnix: BASE, toUnix: BASE + 900 };
    const warm = () => createAggregationJob(db, { ...request, idempotencyKey: `live-warmup:window:${randomUUID()}` }, limits);
    await expect(warm()).rejects.toMatchObject({ code: "collection_disabled" });
    await seed([BASE, BASE + 60]);
    await setCollectionTarget(db, id, true);
    const first = await warm(), second = await warm();
    const manual = await createAggregationJob(db, { ...request, idempotencyKey: randomUUID() }, limits);
    const lane = new AggregationWorker(db, limits, () => BASE + 900, error => errors.push(error), {
      catchupOnly: true, afterRead: async () => { await setCollectionTarget(db, id, false); },
    });
    workers.push(lane);
    expect(await lane.pollOnce(1)).toBe(1);
    await expect(warm()).rejects.toMatchObject({ code: "collection_disabled" });
    const jobs = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).execute();
    for (const job of [first, second]) expect(jobs.find(j => j.id === job.id)).toMatchObject({ status: "cancelled", lease_token: null });
    expect(jobs.find(j => j.id === manual.id)?.status).toBe("queued");
    expect(await db.selectFrom("aggregation_fences").selectAll().where("instrument_id", "=", id).execute()).toEqual([]);
    expect(await db.selectFrom("aggregated_candles").selectAll().where("instrument_id", "=", id).execute()).toEqual([]);
    expect(errors).toEqual([]);
  });

  it("reduces dedicated catch-up concurrency on a slow aggregation query", async () => {
    const capacity = new CatchupCapacity(2, 8);
    const monitored = createDb(scopedUrl, { max: 1, statementTimeoutMs: 5000, onQueryPressure: () => capacity.pressure() });
    try {
      await sql`select 1`.execute(monitored);
      expect(capacity.allows(1)).toBe(true);
      await sql`select pg_sleep(1.05)`.execute(monitored);
      expect(capacity.allows(1)).toBe(false);
      expect(capacity.allows(0)).toBe(true);
    } finally { await monitored.destroy(); }
  });

  it.each(["full", "large", "local", "owner", "owner5000"])("keeps fresh closes moving during window admission (%s)", async mode => {
    await seed([BASE]);
    await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(64);
    const other = await instrument();
    await setCollectionTarget(db, other, true);
    await sql`INSERT INTO candles(instrument_id,open_time,open,high,low,close,volume,quote_turnover)
      SELECT ${other},to_timestamp(${BASE}::bigint-n*60),10,12,9,11,1,11 FROM generate_series(1,11520) n`.execute(db);
    await createAggregationJob(db, { instrumentId: other, timeframes: ["1h"], fromUnix: BASE - 11520 * 60,
      toUnix: BASE, idempotencyKey: `live-warmup:window:${randomUUID()}` });
    const small = aggregationPageBudget(1000, 1).estimatedBytes, large = aggregationPageBudget(5000, 1).estimatedBytes;
    const full = aggregationPageBudget(11520, 1).estimatedBytes;
    const budget = mode === "local" ? small : mode === "large" ? large : full;
    const memory = new HistoryPageMemory(() => (512 << 20) + budget);
    const requests: number[] = [];
    const fresh = new AggregationWorker(db, DEFAULT_AGGREGATION_LIMITS, () => BASE + 120, e => errors.push(e), { liveOnly: true }, memory);
    let close: Promise<number> | undefined;
    const warm = new AggregationWorker(db, DEFAULT_AGGREGATION_LIMITS, () => BASE + 120, e => errors.push(e), {
      catchupOnly: true, afterRead: async () => {
        if (close) return;
        expect(memory.tryReserve(budget)).toBeUndefined();
        await seed([BASE + 60]);
        close = fresh.pollOnce(1);
        if (mode !== "full") await close;
      },
    }, memory, { isBusy: false, runPage: async (bytes, work) => {
      requests.push(bytes);
      if ((mode === "owner" && bytes > small) || (mode === "owner5000" && bytes > large)) return false;
      await work();
      return true;
    } });
    workers.push(warm, fresh);
    await warm.pollOnce(1);
    expect(await close).toBe(1);
    expect(errors).toEqual([]);
    expect(requests).toEqual({ full: [full], large: [large], local: [small], owner: [full, large, small], owner5000: [full, large] }[mode]);
    const cursor = async (instrumentId: number) => Number((await db.selectFrom("aggregation_jobs").select("cursor_unix")
      .where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow()).cursor_unix);
    expect(await cursor(id)).toBe(BASE + 120);
    const consumed = mode === "full" ? 11520 : mode === "large" || mode === "owner5000" ? 5000 : 1000;
    expect(await cursor(other)).toBe(BASE - (11520 - consumed) * 60);
    memory.tryReserve(budget)!();
    if (mode === "full") {
      const page = await readCandles(db, { instrumentId: other, from: new Date((BASE - 11520 * 60) * 1000), to: new Date(BASE * 1000), limit: 11520 });
      expect(page.candles).toHaveLength(5000);
      expect(page.nextCursorUnix).not.toBeNull();
    }
    await warm.pollOnce(12);
    const rows = await db.selectFrom("aggregated_candles").select(["open_time_unix", "real_minutes", "volume", "quote_turnover"])
      .where("instrument_id", "=", other).orderBy("open_time_unix").execute();
    expect(rows).toEqual(Array.from({ length: 192 }, (_, i) => ({ open_time_unix: String(BASE - (192 - i) * 3600),
      real_minutes: 60, volume: "60", quote_turnover: "660" })));
    expect(errors).toEqual([]);
  });

  it("defers live catch-up under memory pressure without blocking fresh closes", async () => {
    await seed([BASE]);
    await setCollectionTarget(db, id, true);
    const bytes = aggregationPageBudget(limits.pageSize, TIMEFRAMES.length).estimatedBytes;
    const memory = new HistoryPageMemory(() => (512 << 20) + bytes);
    const release = memory.tryReserve(bytes)!;
    const lane = new AggregationWorker(db, limits, () => BASE + 60, error => errors.push(error), {}, memory);
    workers.push(lane);
    const live = () => db.selectFrom("aggregation_jobs").selectAll().where("kind", "=", "live").executeTakeFirstOrThrow();
    await lane.pollOnce(1);
    const waiting = await live();
    expect(waiting).toMatchObject({ status: "queued", error: "waiting_history_memory", lease_token: null });
    expect(Number(waiting.cursor_unix)).toBe(bucketBounds("1M", BASE).openTimeUnix);
    await db.updateTable("aggregation_jobs").set({ not_before: sql`now()+interval '1 minute'` }).where("id", "=", waiting.id).execute();
    expect(await lane.pollOnce(1)).toBe(0);
    release();
    await db.updateTable("aggregation_jobs").set({ not_before: new Date(0) }).where("id", "=", waiting.id).execute();
    await lane.pollOnce(64);
    expect(liveProgress((await live()).checkpoint)?.phase).toBe("fresh");
    const hold = memory.tryReserve(bytes)!;
    await seed([BASE + 60]);
    const fresh = new AggregationWorker(db, limits, () => BASE + 120, error => errors.push(error), { liveOnly: true }, memory);
    workers.push(fresh);
    await fresh.pollOnce(1);
    expect(Number((await live()).cursor_unix)).toBe(BASE + 120);
    hold();
    expect(errors).toEqual([]);
  });

  it("prioritizes live warmup over older month work without starving admitted catch-up", async () => {
    const month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([...Array.from({ length: 10 }, (_, n) => month + n * 60),
      ...Array.from({ length: 10 }, (_, n) => BASE - 86400 + n * 60), BASE]);
    await setCollectionTarget(db, id, true);
    await worker(BASE + 60).pollOnce(1);
    const live = () => db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    const before = await live();
    expect(liveProgress(before.checkpoint)?.admitted).toBe(true);
    const warmup = await createAggregationJob(db, { instrumentId: id, timeframes: ["15m", "30m", "1h"],
      fromUnix: BASE - 86400, toUnix: BASE, idempotencyKey: `live-warmup:${randomUUID()}` }, limits);
    const capacity = new CatchupCapacity(2, 8);
    capacity.pressure();
    const catchupLane = { capacity, index: 1 };
    const busy: number[] = [];
    const lane = new AggregationWorker(db, limits, () => BASE + 60, error => errors.push(error), {
      catchupOnly: true, catchupLane, afterRead: () => { busy.push(capacity.snapshot().busy); return Promise.resolve(); },
    });
    workers.push(lane);
    expect(await lane.pollOnce(1)).toBe(0);
    expect(capacity.snapshot()).toMatchObject({ busy: 0, limitedBy: "database", limit: 1 });
    catchupLane.index = 0;
    await lane.pollOnce(1);
    expect(busy).toEqual([1]);
    expect(capacity.snapshot().busy).toBe(0);
    expect(capacity.snapshot().lastClaimMs).toBeGreaterThanOrEqual(0);
    expect((await live()).cursor_unix).toBe(before.cursor_unix);
    const progress = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", warmup.id).executeTakeFirstOrThrow();
    expect(Number(progress.cursor_unix)).toBeGreaterThan(BASE - 86400);
    expect(progress.status).toBe("queued");
    await lane.pollOnce(1);
    expect(Number((await live()).cursor_unix)).toBeGreaterThan(Number(before.cursor_unix));
    expect(errors).toEqual([]);
  });

  it("admits catch-up and advances history even when the planner keeps refilling the queue", async () => {
    const other = await instrument(), month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([...Array.from({ length: 10 }, (_, n) => month + n * 60), BASE]);
    await setCollectionTarget(db, id, true);
    const bounded = { ...limits, maxPendingJobs: 2 };
    const w = new AggregationWorker(db, bounded, () => BASE + 60, error => errors.push(error)); workers.push(w);
    const history = () => createAggregationJob(db, { instrumentId: other, timeframes: ["2m"], fromUnix: BASE - 86400, toUnix: BASE, idempotencyKey: randomUUID() }, bounded);
    const first = await history();
    await w.pollOnce(0);
    await expect(history()).rejects.toMatchObject({ code: "aggregation_capacity" });
    await w.pollOnce(4);
    const jobs = await db.selectFrom("aggregation_jobs").selectAll().execute();
    expect(Number(jobs.find(j => j.kind === "live")!.cursor_unix)).toBeGreaterThan(month);
    expect(Number(jobs.find(j => j.id === first.id)!.cursor_unix)).toBeGreaterThan(BASE - 86400);
    expect(Number((await aggregationBudget(db, limits)).pending)).toBeLessThanOrEqual(2);
    expect(errors).toEqual([]);
  });

  it("history and admitted bootstrap share queue reservations while pending raw intent is retained", async () => {
    const other = await instrument(), month = bucketBounds("1M", BASE).openTimeUnix;
    await seed([...Array.from({ length: 6 }, (_, n) => month + n * 60), BASE]); await setCollectionTarget(db, id, true);
    const history = await createAggregationJob(db, { instrumentId: other, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, limits);
    await db.updateTable("aggregation_jobs").set({ not_before: new Date(Date.now() + 600_000) }).where("id", "=", history.id).execute();
    const bounded = { ...limits, maxPendingJobs: 1 };
    const w = new AggregationWorker(db, bounded, () => BASE + 60, (error) => errors.push(error)); workers.push(w);
    await w.pollOnce(1);
    let live = await db.selectFrom("aggregation_jobs").selectAll().where("instrument_id", "=", id).where("kind", "=", "live").executeTakeFirstOrThrow();
    expect(live).toMatchObject({ error: "waiting_live_capacity" });
    expect(liveProgress(live.checkpoint)?.admitted).toBe(false);
    expect((await listAggregationTargets(db, id)).filter((target) => target.enabled)).toHaveLength(11);
    await cancelAggregationJob(db, history.id); await w.pollOnce(1);
    live = await db.selectFrom("aggregation_jobs").selectAll().where("id", "=", live.id).executeTakeFirstOrThrow();
    expect(liveProgress(live.checkpoint)).toMatchObject({ phase: "bootstrap", admitted: true });
    expect(Number((await aggregationBudget(db, limits)).pending)).toBe(1);
    await expect(createAggregationJob(db, { instrumentId: other, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, bounded))
      .rejects.toMatchObject({ code: "aggregation_capacity" });
    expect(errors).toEqual([]);
  });

  it("reserves an inclusive pending raw range and keeps derived admission below the unchanged database/raw reserve", async () => {
    await db.insertInto("backfill_jobs").values({ instrument_id: id, from_ts: new Date(BASE * 1000), to_ts: new Date(BASE * 1000), status: "queued",
      checkpoint_ts: null, requested_by: ["live-budget-fixture"], error: null }).execute();
    const budget = await aggregationBudget(db, limits);
    expect(Number(budget.reserved)).toBe(limits.estimatedBytesPerMinute + 4096);
    await expect(createAggregationJob(db, { instrumentId: id, timeframes: ["2m"], fromUnix: BASE, toUnix: BASE + 120, idempotencyKey: randomUUID() }, {
      ...limits, maxDatabaseBytes: Number(budget.bytes) + Number(budget.reserved) + limits.estimatedBytesPerMinute * 2 - 1,
    })).rejects.toMatchObject({ code: "aggregation_capacity" });
    expect(await db.selectFrom("aggregation_jobs").select("id").execute()).toEqual([]);
    expect(await db.selectFrom("collection_targets").select("instrument_id").execute()).toEqual([]);
  });
});
