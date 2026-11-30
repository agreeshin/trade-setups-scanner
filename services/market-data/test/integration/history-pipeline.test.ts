import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { sql, type Kysely } from "kysely";
import { buildApp } from "../../src/app.js";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { ensureInstrument, ensureInstruments } from "../../src/storage/instruments.js";
import { insertCandles } from "../../src/storage/candles.js";
import { insertNoTradeVerification } from "../../src/storage/verifications.js";
import { buildCoverageSummaryPage } from "../../src/storage/coverage-summaries.js";
import { AggregationWorker } from "../../src/aggregation/runtime.js";
import { DEFAULT_AGGREGATION_LIMITS, readAggregateCandles } from "../../src/aggregation/storage.js";
import { TIMEFRAMES } from "../../src/aggregation/model.js";
import { createBackfillPlan, getBackfillPlan, cancelBackfillPlan, topUpBackfillPlans, listBackfillPlanItems, type BackfillPipeline } from "../../src/ingest/plans.js";
import { DEFAULT_BACKFILL_ADMISSION_LIMITS, missingBackfillMinutes, requestBackfill, runBackfillJobOnce } from "../../src/ingest/backfill.js";
import { setCollectionTarget } from "../../src/ingest/continuous.js";
import { BybitClient } from "../../src/ingest/bybit.js";
import { AdaptiveGate, DEFAULT_GATE_LIMITS } from "../../src/ingest/gate.js";
import { FakeClock } from "../../src/ingest/clock.js";

// Explicit disposable DB only; never infer the application's .env destination.
const url = process.env.HISTORY_PIPELINE_TEST_DATABASE_URL;
const FROM = Date.UTC(2024, 0, 1) / 1000;
// The population fixture proves two closed raw minutes + current higher heads,
// not a month-long sparse traversal/throughput budget. Keep its clock at the
// requested endpoint now that empty effective ranges are deliberately paged.
const FIXTURE_NOW = FROM + 120;
const at = (n: number) => new Date((FROM + n * 60) * 1000);
const bar = (n: number) => ({ openTime: at(n), open: "1", high: "2", low: "0.5", close: "1.5", volume: "0.1", quoteTurnover: "0.01" });
const rawLimits = { ...DEFAULT_BACKFILL_ADMISSION_LIMITS };
const aggLimits = { ...DEFAULT_AGGREGATION_LIMITS, pageSize: 1000 };
const headers = { "x-api-key": "pipeline-fixture" };
interface WirePlan { id: number; pipeline: BackfillPipeline }

describe.skipIf(!url)("ordinary durable raw to all-HTF history", () => {
  const schema = `history_pipeline_${randomUUID().replaceAll("-", "")}`;
  let root: Kysely<MarketDataDB>, db: Kysely<MarketDataDB>;
  const errors: unknown[] = [];
  const worker = (limits = aggLimits) => new AggregationWorker(db, limits, () => FIXTURE_NOW, (e) => errors.push(e), { backfillLimits: rawLimits });
  const instrument = () => ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: `PIPE${randomUUID().replaceAll("-", "")}USDT` });
  const request = (ids: number[], idempotencyKey = randomUUID(), minutes = 2) => ({
    instrumentIds: ids, fromTs: at(0), toTs: at(minutes - 1), requestedBy: "same-caller", idempotencyKey,
  });
  function observeWorkInspections(afterInspection?: () => Promise<void>) {
    // Query IDs live only until their one test-local source-count result. The
    // independent connection probes the lock before the caller can continue.
    const pending = new Set<unknown>(), admissionLockAvailable: boolean[] = [];
    let inspections = 0;
    const observed = db.withPlugin({ transformQuery: ({ node, queryId }) => {
      if (node.kind === "RawNode" && node.sqlFragments.join("").includes("WITH markers AS")) {
        inspections++; pending.add(queryId);
      }
      return node;
    }, transformResult: async ({ result, queryId }) => {
      if (pending.delete(queryId)) {
        const probe = await db.transaction().execute((tx) => sql<{ available: boolean }>`SELECT pg_try_advisory_xact_lock(72423413) available`.execute(tx));
        const available = probe.rows[0]!.available;
        admissionLockAvailable.push(available);
        // Never deadlock an intentionally RED old implementation by trying to
        // submit a competing job while it still owns the global lock.
        if (available) await afterInspection?.();
      }
      return result;
    } });
    return { observed, admissionLockAvailable, inspections: () => inspections };
  }
  async function finish(id: number, maxTicks = 30) {
    for (let n = 0; n < maxTicks; n++) {
      if ((await getBackfillPlan(db, id))?.pipeline?.status === "done") break;
      await worker().pollOnce(64);
    }
    expect(errors).toEqual([]);
    expect((await getBackfillPlan(db, id))?.pipeline?.status).toBe("done");
  }
  beforeAll(async () => {
    root = createDb(url!); await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root);
    const scoped = new URL(url!); scoped.searchParams.set("options", `-c search_path=${schema}`);
    db = createDb(scoped.toString());
    const migration = await createMigrator(db, schema).migrateToLatest();
    if (migration.error) throw new Error("pipeline migrations failed", { cause: migration.error });
  });
  beforeEach(async () => {
    errors.length = 0;
    await sql`TRUNCATE backfill_plans,backfill_jobs,aggregation_jobs,aggregation_targets,aggregation_heads,aggregated_candles,
      aggregation_dirty,instruments CASCADE`.execute(db);
  });
  afterAll(async () => {
    await db?.destroy();
    if (root) { await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root); await root.destroy(); }
  });

  it("reuses a long saved/no-trade interval without raw admission, traffic or live intent changes", async () => {
    const id = await instrument();
    await insertCandles(db, id, [bar(0), bar(1)]);
    // Union + real precedence: overlapping markers must not manufacture a
    // negative work count or hide a genuinely uncovered minute.
    const minutes = 184 * 1440;
    await insertNoTradeVerification(db, { instrumentId: id, fromTs: at(0), toTs: at(minutes - 2), source: "download" });
    await insertNoTradeVerification(db, { instrumentId: id, fromTs: at(1), toTs: at(minutes - 1), source: "repair" });
    expect(await missingBackfillMinutes(db, id, at(0), at(minutes - 1))).toBe(0);
    await setCollectionTarget(db, id, false);
    const before = await db.selectFrom("candle_insert_heads").selectAll().where("instrument_id", "=", id).execute();
    const planId = await createBackfillPlan(db, request([id], randomUUID(), minutes),
      { ...rawLimits, maxWorkMinutes: 1, maxPendingJobs: 0, maxDatabaseBytes: 1 }, { ...aggLimits, maxDatabaseBytes: 1 });
    expect(await db.selectFrom("backfill_jobs").selectAll().execute()).toEqual([]);
    expect((await getBackfillPlan(db, planId))?.pipeline).toMatchObject({ totalInstruments: 1, raw: { done: 1 }, htf: { throttled: 1 } });
    expect((await listBackfillPlanItems(db, planId)).items[0]).toMatchObject({ rawJobId: null, htfError: "aggregation_capacity" });
    await topUpBackfillPlans(db, rawLimits, planId, aggLimits);
    const jobs = await db.selectFrom("aggregation_jobs").selectAll().execute();
    expect(jobs).toHaveLength(1); expect(jobs[0]!.timeframes).toEqual(TIMEFRAMES);
    expect(await db.selectFrom("collection_targets").select("enabled").where("instrument_id", "=", id).executeTakeFirst()).toEqual({ enabled: false });
    expect(await db.selectFrom("aggregation_targets").select("enabled").execute()).toEqual(Array.from({ length: 11 }, () => ({ enabled: false })));
    expect(await db.selectFrom("candle_insert_heads").selectAll().where("instrument_id", "=", id).execute()).toEqual(before);
  });

  it("inspects plan work once outside the global admission lock and reuses that local count", async () => {
    const iid = await instrument();
    const probe = observeWorkInspections();
    const id = await createBackfillPlan(probe.observed, request([iid]));
    expect(probe.inspections()).toBe(1);
    expect(probe.admissionLockAvailable).toEqual([true]);
    expect((await getBackfillPlan(db, id))?.pipeline?.raw.queued).toBe(1);
  });

  it("inspects direct work outside admission then rechecks covering work after source changes", async () => {
    const iid = await instrument();
    let concurrentJob: number | undefined;
    const input = { instrumentId: iid, fromTs: at(0), toTs: at(1), requestedBy: "direct-before-inspection" };
    const probe = observeWorkInspections(async () => {
      await insertCandles(db, iid, [bar(0), bar(1)]);
      concurrentJob = await requestBackfill(db, { ...input, requestedBy: "concurrent-after-inspection" });
    });
    // The first inspection sees two missing minutes, beyond this limit. A
    // covering job admitted during inspection must still coalesce first.
    const id = await requestBackfill(probe.observed, input, { ...rawLimits, maxWorkMinutes: 1 });
    expect(id).toBe(concurrentJob);
    expect(probe.inspections()).toBe(1);
    expect(probe.admissionLockAvailable).toEqual([true]);
    expect(await requestBackfill(probe.observed, { ...input, requestedBy: "third-interest" }, {
      ...rawLimits, maxWorkMinutes: 0, maxPendingJobs: 0, maxDatabaseBytes: 1,
    })).toBe(id);
    expect(probe.inspections()).toBe(1); // The active-cover fast path never scans.
    expect((await db.selectFrom("backfill_jobs").selectAll().execute())).toHaveLength(1);
    expect((await db.selectFrom("backfill_jobs").select("requested_by").where("id", "=", id).executeTakeFirstOrThrow()).requested_by)
      .toEqual(["concurrent-after-inspection", "direct-before-inspection", "third-interest"]);
  });

  it("links and executes cached instruments before another instrument's raw finishes, then resumes", async () => {
    const cached = await instrument(), fresh = await instrument();
    await insertCandles(db, cached, [bar(0), bar(1)]);
    const id = await createBackfillPlan(db, request([cached, fresh]), rawLimits, aggLimits);
    await worker().pollOnce(1);
    expect((await getBackfillPlan(db, id))).toMatchObject({ status: "completed", pipeline: { raw: { done: 1, queued: 1 }, htf: { done: 1, waiting_raw: 1 }, completedInstruments: 1 } });
    expect((await readAggregateCandles(db, { instrumentId: cached, timeframe: "2m", fromUnix: FROM, toUnix: FROM + 120 })).candles[0]).toMatchObject({ realComplete: true, candle: { volume: "0.2" } });
    // Ordinary raw worker completed while aggregate runtime was down.
    await insertCandles(db, fresh, [bar(0), bar(1)]);
    await db.updateTable("backfill_jobs").set({ status: "done", checkpoint_ts: at(1) }).where("instrument_id", "=", fresh).execute();
    await finish(id); // Fresh worker instance reconnects saved linkage.
    expect(await db.selectFrom("aggregation_jobs").selectAll().execute()).toHaveLength(2);
  });

  it("keeps keyed lost-ACK retries distinct from new demands after terminal/cancelled work", async () => {
    const iid = await instrument(); await insertCandles(db, iid, [bar(0), bar(1)]);
    const input = request([iid]);
    const ids = await Promise.all([createBackfillPlan(db, input), createBackfillPlan(db, input)]);
    expect(ids[0]).toBe(ids[1]);
    const child = (await listBackfillPlanItems(db, ids[0])).items[0]!.aggregationJobId;
    await finish(ids[0]);
    expect(await createBackfillPlan(db, input)).toBe(ids[0]);
    expect((await listBackfillPlanItems(db, ids[0])).items[0]!.aggregationJobId).toBe(child);
    await expect(createBackfillPlan(db, { ...input, toTs: at(3) })).rejects.toThrow("idempotency_conflict");
    const newId = await createBackfillPlan(db, { ...input, idempotencyKey: randomUUID() });
    expect(newId).not.toBe(ids[0]); await cancelBackfillPlan(db, newId);
    expect(await createBackfillPlan(db, { ...input, idempotencyKey: randomUUID() })).not.toBe(newId);
    // Legacy callers without keys still create intentional new demands.
    const unkeyed = { instrumentIds: input.instrumentIds, fromTs: input.fromTs, toTs: input.toTs, requestedBy: input.requestedBy };
    expect(await createBackfillPlan(db, unkeyed)).not.toBe(await createBackfillPlan(db, unkeyed));
  });

  it("cancels only one same-caller plan's raw interest and preserves direct/live interest", async () => {
    const iid = await instrument();
    const direct = await requestBackfill(db, { instrumentId: iid, fromTs: at(0), toTs: at(1), requestedBy: "same-caller" });
    await requestBackfill(db, { instrumentId: iid, fromTs: at(0), toTs: at(1), requestedBy: "continuous" });
    const a = await createBackfillPlan(db, request([iid])), b = await createBackfillPlan(db, request([iid]));
    await Promise.all([cancelBackfillPlan(db, a), topUpBackfillPlans(db)]);
    let raw = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", direct).executeTakeFirstOrThrow();
    expect(raw.status).toBe("queued"); expect(raw.requested_by).toEqual(expect.arrayContaining(["same-caller", "continuous", `same-caller:plan:${b}`]));
    expect(raw.requested_by).not.toContain(`same-caller:plan:${a}`);
    await cancelBackfillPlan(db, b);
    raw = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", direct).executeTakeFirstOrThrow();
    expect(raw.requested_by).toEqual(["same-caller", "continuous"]);
  });

  it("fences a cancelled aggregate publisher without cancelling overlapping history or live", async () => {
    const iid = await instrument(); await insertCandles(db, iid, [bar(0), bar(1)]);
    const a = await createBackfillPlan(db, request([iid])), b = await createBackfillPlan(db, request([iid]));
    const aJob = (await listBackfillPlanItems(db, a)).items[0]!.aggregationJobId;
    const bJob = (await listBackfillPlanItems(db, b)).items[0]!.aggregationJobId;
    await new AggregationWorker(db, aggLimits, () => FIXTURE_NOW, (e) => errors.push(e), {
      afterRead: async (job) => { if (job.id === aJob) await cancelBackfillPlan(db, a); },
    }).pollOnce(1);
    expect(await db.selectFrom("aggregation_jobs").select("status").where("id", "=", aJob!).executeTakeFirst()).toEqual({ status: "cancelled" });
    expect(await db.selectFrom("aggregation_jobs").select("status").where("id", "=", bJob!).executeTakeFirst()).toEqual({ status: "queued" });
    await finish(b); expect(errors).toEqual([]);
  });

  it("keeps requestedByCaller and raw Cancel scoped to direct interest, not same-caller plans", async () => {
    const iid = await instrument();
    const app = await buildApp({ db, apiKeys: [headers["x-api-key"]], openApiEnabled: false });
    try {
      const payload = { instrumentIds: [iid], fromUnix: FROM, toUnix: FROM + 120 };
      const a = (await app.inject({ method: "POST", url: "/v1/backfill-plans", headers, payload: { ...payload, idempotencyKey: randomUUID() } })).json<{ plan: WirePlan }>().plan;
      const b = (await app.inject({ method: "POST", url: "/v1/backfill-plans", headers, payload: { ...payload, idempotencyKey: randomUUID() } })).json<{ plan: WirePlan }>().plan;
      let job = (await app.inject({ method: "GET", url: "/v1/backfill-jobs", headers })).json<{ jobs: { id: number; requestedByCaller: boolean }[] }>().jobs[0]!;
      expect(job.requestedByCaller).toBe(false);
      const before = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
      expect((await app.inject({ method: "POST", url: `/v1/backfill-jobs/${job.id}/cancel`, headers })).statusCode).toBe(409);
      expect(await db.selectFrom("backfill_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow()).toEqual(before);
      // Add direct and continuous interests to that same physical raw job.
      const direct = await app.inject({ method: "POST", url: "/v1/backfill-jobs", headers,
        payload: { instrumentId: iid, fromUnix: FROM, toUnix: FROM + 120 } });
      expect(direct.json<{ job: { requestedByCaller: boolean } }>().job.requestedByCaller).toBe(true);
      await requestBackfill(db, { instrumentId: iid, fromTs: at(0), toTs: at(1), requestedBy: "continuous" });
      expect((await app.inject({ method: "POST", url: `/v1/backfill-jobs/${job.id}/cancel`, headers })).statusCode).toBe(200);
      job = (await app.inject({ method: "GET", url: "/v1/backfill-jobs", headers })).json<{ jobs: { id: number; requestedByCaller: boolean }[] }>().jobs[0]!;
      expect(job.requestedByCaller).toBe(false);
      let raw = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
      expect(raw.status).toBe("queued"); expect(raw.requested_by).toEqual([...before.requested_by, "continuous"]);
      await app.inject({ method: "POST", url: `/v1/backfill-plans/${a.id}/cancel`, headers });
      raw = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", job.id).executeTakeFirstOrThrow();
      expect(raw.requested_by).toContain("continuous");
      expect(raw.requested_by.some((s) => s.endsWith(`:plan:${b.id}`))).toBe(true);
      expect(raw.requested_by.some((s) => s.endsWith(`:plan:${a.id}`))).toBe(false);
    } finally { await app.close(); }
  });

  it("cancels multi-instrument children in ascending instrument order without touching overlapping plan fences", async () => {
    const ids = [await instrument(), await instrument(), await instrument()].sort((a, b) => a - b);
    for (const iid of ids) await insertCandles(db, iid, [bar(0), bar(1)]);
    const a = await createBackfillPlan(db, request(ids)), b = await createBackfillPlan(db, request([...ids].reverse()));
    const links = await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", a).orderBy("instrument_id", "desc").execute();
    const otherLinks = await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", b).execute();
    // Adversarial heap order prevents relying on the original sorted INSERT.
    // The SQL-order assertion below also remains deterministic if PostgreSQL
    // happens to choose an index scan that already visits the primary key.
    await db.deleteFrom("backfill_plan_items").where("plan_id", "=", a).execute();
    await db.insertInto("backfill_plan_items").values(links).execute();
    for (const item of [...links, ...otherLinks]) await db.insertInto("aggregation_fences").values({
      job_id: item.aggregation_job_id!, instrument_id: item.instrument_id, from_unix: String(FROM), to_unix: String(FROM + 120),
    }).execute();
    const otherJobs = otherLinks.map((item) => item.aggregation_job_id!);
    const savedFences = await db.selectFrom("aggregation_fences").selectAll().where("job_id", "in", otherJobs).orderBy("instrument_id").execute();
    await sql`CREATE TABLE cancellation_order_fixture (sequence integer GENERATED ALWAYS AS IDENTITY, instrument_id integer NOT NULL)`.execute(db);
    await sql`CREATE FUNCTION record_cancellation_order_fixture() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN INSERT INTO cancellation_order_fixture(instrument_id) VALUES(OLD.instrument_id); RETURN OLD; END
    $$`.execute(db);
    await sql`CREATE TRIGGER record_cancellation_order_fixture AFTER DELETE ON aggregation_fences
      FOR EACH ROW EXECUTE FUNCTION record_cancellation_order_fixture()`.execute(db);
    let selectedOrder: string | undefined;
    const observed = db.withPlugin({ transformQuery: ({ node }) => {
      const query = JSON.stringify(node);
      if (node.kind === "SelectQueryNode" && query.includes('"backfill_plan_items"') && query.includes('"aggregation_job_id"'))
        selectedOrder = JSON.stringify(node.orderBy);
      return node;
    }, transformResult: ({ result }) => Promise.resolve(result) });
    try {
      expect(await cancelBackfillPlan(observed, a)).toBe(true);
      expect(selectedOrder).toContain('"instrument_id"');
      expect(selectedOrder).toContain('"asc"');
      expect((await sql<{ instrument_id: number }>`SELECT instrument_id FROM cancellation_order_fixture ORDER BY sequence`.execute(db))
        .rows.map((row) => row.instrument_id)).toEqual(ids);
      expect(await db.selectFrom("aggregation_fences").selectAll().where("job_id", "in", otherJobs).orderBy("instrument_id").execute()).toEqual(savedFences);
      expect((await db.selectFrom("aggregation_jobs").select("status").where("id", "in", otherJobs).execute()).map((row) => row.status)).toEqual(["queued", "queued", "queued"]);
      expect((await getBackfillPlan(db, b))?.status).toBe("completed");
    } finally {
      await sql`DROP TRIGGER record_cancellation_order_fixture ON aggregation_fences`.execute(db);
      await sql`DROP FUNCTION record_cancellation_order_fixture()`.execute(db);
      await sql`DROP TABLE cancellation_order_fixture`.execute(db);
    }
  });

  it("never retrofits a version-zero completed plan during startup scheduling", async () => {
    const iid = await instrument(); await insertCandles(db, iid, [bar(0), bar(1)]);
    const p = await db.insertInto("backfill_plans").values({ from_ts: at(0), to_ts: at(1), status: "completed", requested_by: "legacy" }).returning("id").executeTakeFirstOrThrow();
    await db.insertInto("backfill_plan_items").values({ plan_id: p.id, instrument_id: iid, status: "enqueued" }).execute();
    const before = await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", p.id).execute();
    await worker().pollOnce();
    expect(await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", p.id).execute()).toEqual(before);
    expect((await getBackfillPlan(db, p.id))?.pipeline).toBeNull();
    expect(await db.selectFrom("aggregation_jobs").selectAll().execute()).toEqual([]);
  });

  it("serializes real phase fields, cursor details, resource waits and idempotency errors through TypeBox", async () => {
    const iid = await instrument(); await insertCandles(db, iid, [bar(0), bar(1)]);
    const app = await buildApp({ db, apiKeys: [headers["x-api-key"]], openApiEnabled: true, aggregationLimits: { ...aggLimits, maxPendingJobs: 0 } });
    try {
      const payload = { instrumentIds: [iid], fromUnix: FROM, toUnix: FROM + 120, idempotencyKey: randomUUID() };
      const created = await app.inject({ method: "POST", url: "/v1/backfill-plans", headers, payload });
      expect(created.statusCode).toBe(202);
      const plan = created.json<{ plan: WirePlan }>().plan;
      expect(plan).toMatchObject({ status: "completed", pipeline: { version: 1, totalInstruments: 1, completedInstruments: 0, raw: { done: 1 }, htf: { throttled: 1 } } });
      expect(plan.pipeline.timeframes).toEqual(TIMEFRAMES);
      expect((await app.inject({ method: "POST", url: "/v1/backfill-plans", headers, payload })).json<{ plan: WirePlan }>().plan.id).toBe(plan.id);
      expect((await app.inject({ method: "POST", url: "/v1/backfill-plans", headers, payload: { ...payload, toUnix: FROM + 180 } })).statusCode).toBe(409);
      const detail = await app.inject({ method: "GET", url: `/v1/backfill-plans/${plan.id}/items?limit=1`, headers });
      expect(detail.json()).toMatchObject({ items: [{ rawStatus: "done", htfStatus: "throttled", rawJobId: null, aggregationJobId: null, htfError: "aggregation_capacity", aggregationCursorUnix: null }], nextAfterInstrumentId: null });
      expect((await app.inject({ method: "GET", url: `/v1/backfill-plans/${plan.id}`, headers })).json<{ plan: WirePlan }>().plan.pipeline).toEqual(plan.pipeline);
      expect((await app.inject({ method: "GET", url: "/v1/backfill-plans", headers })).json<{ plans: WirePlan[] }>().plans[0]!.pipeline).toEqual(plan.pipeline);
      expect((await app.inject({ method: "GET", url: `/v1/backfill-plans/${plan.id}/items` })).statusCode).toBe(401);
      await topUpBackfillPlans(db, rawLimits, plan.id, aggLimits); await finish(plan.id);
      expect((await app.inject({ method: "GET", url: `/v1/backfill-plans/${plan.id}`, headers })).json<{ plan: WirePlan }>().plan.pipeline).toMatchObject({ status: "done", completedInstruments: 1, htf: { done: 1 } });
    } finally { await app.close(); }
  });

  it("retains 834 cached + 16 new instruments, fetches only the 16 raw holes and computes all 850 children", async () => {
    const ids = (await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" }, Array.from({ length: 850 }, (_, n) => `P850_${n}USDT`))).map((i) => i.id);
    for (const id of ids.slice(0, 834)) await insertCandles(db, id, [bar(0), bar(1)]);
    const planId = await createBackfillPlan(db, request(ids));
    // No worker/exchange/browser is required to retain the complete demand.
    expect((await getBackfillPlan(db, planId))?.pipeline?.totalInstruments).toBe(850);
    for (let n = 0; n < 15; n++) await topUpBackfillPlans(db);
    let plan = await getBackfillPlan(db, planId);
    expect(plan).toMatchObject({ status: "completed", pipeline: { totalInstruments: 850, raw: { done: 834, queued: 16 }, htf: { queued: 100, waiting_raw: 16 } } });
    expect(plan!.pipeline!.htf.pending + plan!.pipeline!.htf.throttled).toBe(734);
    expect(await db.selectFrom("backfill_jobs").selectAll().execute()).toHaveLength(16);
    let calls = 0;
    const clock = new FakeClock((FROM + 600) * 1000);
    const client = new BybitClient({ fetch: (url) => {
      calls++;
      const params = new URL(url).searchParams;
      expect(params.get("interval")).toBe("1");
      expect(Number(params.get("start"))).toBe(FROM * 1000);
      expect(Number(params.get("end"))).toBe((FROM + 60) * 1000);
      return Promise.resolve({ status: 200, headers: new Map(), bodyText: JSON.stringify({ retCode: 0, result: { list: [1, 0].map((n) => [String(at(n).getTime()), "1", "2", "0.5", "1.5", "0.1", "0.01"]) } }) });
    } }, new AdaptiveGate({ ...DEFAULT_GATE_LIMITS, initialIntervalMs: 1, minIntervalMs: 1 }, clock), clock);
    try { for (let n = 0; n < 16; n++) expect(await runBackfillJobOnce({ db, client })).toBe(true); }
    finally { client.close(); }
    expect(calls).toBe(16);
    await finish(planId, 50);
    plan = await getBackfillPlan(db, planId);
    expect(plan?.pipeline).toMatchObject({ completedInstruments: 850, raw: { done: 850 }, htf: { done: 850 } });
    const children = await db.selectFrom("aggregation_jobs").select(["instrument_id", "timeframes", "idempotency_key"]).where("kind", "=", "history").execute();
    expect(children).toHaveLength(850); expect(new Set(children.map((c) => c.instrument_id)).size).toBe(850);
    expect(children.every((c) => JSON.stringify(c.timeframes) === JSON.stringify(TIMEFRAMES))).toBe(true);
    expect((await sql<{ n: number }>`SELECT count(*)::int n FROM aggregated_candles WHERE timeframe='2m' AND real_minutes=2`.execute(db)).rows[0]!.n).toBe(850);
    expect((await sql<{ n: number }>`SELECT count(*)::int n FROM aggregation_heads WHERE timeframe='1M'
      AND real_minutes=2 AND expected_minutes=44640`.execute(db)).rows[0]!.n).toBe(850);
    expect(await db.selectFrom("collection_targets").selectAll().execute()).toEqual([]);
    // Pagination covers all durable items, not the last 100 job DTOs.
    let after = 0, seen = 0;
    for (let n = 0; n < 10; n++) {
      const page = await listBackfillPlanItems(db, planId, after, 100); seen += page.items.length;
      if (page.nextAfterInstrumentId === null) break; after = page.nextAfterInstrumentId;
    }
    expect(seen).toBe(850);
  }, 120_000);
});

describe.skipIf(!url)("008 to 009 history workflow upgrade", () => {
  it("preserves saved state and a completed legacy plan/link through migration and startup scheduling", async () => {
    const schema = `history_upgrade_${randomUUID().replaceAll("-", "")}`;
    const root = createDb(url!);
    let db: Kysely<MarketDataDB> | undefined;
    let created = false;
    try {
      await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root); created = true;
      const scoped = new URL(url!); scoped.searchParams.set("options", `-c search_path=${schema}`);
      const upgradeDb = createDb(scoped.toString()); db = upgradeDb;
      const migrator = createMigrator(upgradeDb, schema);
      const initial = await migrator.migrateTo("008_aggregates");
      if (initial.error) throw new Error("008 upgrade fixture failed", { cause: initial.error });
      const iid = await ensureInstrument(upgradeDb, { exchangeCode: "bybit", category: "linear", symbol: "LEGACY_UPGRADE_USDT" });
      await insertCandles(upgradeDb, iid, [bar(0), bar(1), bar(2), bar(3)]);
      await insertNoTradeVerification(upgradeDb, { instrumentId: iid, fromTs: at(5), toTs: at(6), source: "repair" });
      // Seed shipped 008 state, not the new raw-authoritative setter (which
      // already projects all11 and would not represent this legacy fixture).
      await upgradeDb.insertInto("collection_targets").values({ instrument_id: iid, enabled: false }).execute();
      const raw = await upgradeDb.insertInto("backfill_jobs").values({ instrument_id: iid, from_ts: at(0), to_ts: at(3),
        status: "done", checkpoint_ts: at(3), requested_by: ["legacy-caller"] }).returning("id").executeTakeFirstOrThrow();
      const plan = await upgradeDb.insertInto("backfill_plans").values({ from_ts: at(0), to_ts: at(3), status: "completed", requested_by: "legacy-caller" })
        .returning("id").executeTakeFirstOrThrow();
      await upgradeDb.insertInto("backfill_plan_items").values({ plan_id: plan.id, instrument_id: iid, status: "enqueued", job_id: raw.id }).execute();
      const epoch = await upgradeDb.selectFrom("candle_source_identity").select("epoch").where("id", "=", 1).executeTakeFirstOrThrow();
      const savedJob = randomUUID();
      await upgradeDb.insertInto("aggregation_jobs").values({ id: savedJob, instrument_id: iid, kind: "history", status: "done",
        idempotency_key: "legacy-saved-aggregate", request_hash: "legacy-v1", timeframes: ["2m"],
        from_unix: String(FROM), to_unix: String(FROM + 120), effective_from_unix: String(FROM), effective_to_unix: String(FROM + 120),
        cursor_unix: String(FROM + 120), source_epoch: epoch.epoch,
      }).execute();
      await upgradeDb.insertInto("aggregation_targets").values(["2m", "5m"].map((timeframe) => ({ instrument_id: iid, timeframe, enabled: false }))).execute();
      const savedCandle = { instrument_id: iid, timeframe: "2m", open_time_unix: String(FROM), end_time_unix: String(FROM + 120),
        open: "1", high: "2", low: "0.5", close: "1.5", volume: "0.2", quote_turnover: "0.02",
        real_minutes: 2, expected_minutes: 2, data_through_unix: String(FROM + 120), max_minute_unix: String(FROM + 60),
        quality: { incompleteReasons: [], noTradeMinutes: 0, missingMinutes: 0 },
        provenance: { version: 1, source: "canonical_closed_1m", sourceEpoch: epoch.epoch, jobId: savedJob, sourceThroughUnix: FROM + 120 },
      };
      await upgradeDb.insertInto("aggregated_candles").values(savedCandle).execute();
      await upgradeDb.insertInto("aggregation_heads").values({ ...savedCandle, timeframe: "5m", end_time_unix: String(FROM + 300),
        volume: "0.4", quote_turnover: "0.04", real_minutes: 4, expected_minutes: 5,
        data_through_unix: String(FROM + 240), max_minute_unix: String(FROM + 180),
        quality: { incompleteReasons: ["missing_last_minute"], noTradeMinutes: 0, missingMinutes: 1 },
      }).execute();
      // Retain an actual unfinished coverage-builder checkpoint, not just a
      // finished summary that would miss an accidental bootstrap/reset.
      await upgradeDb.updateTable("coverage_summaries").set({ build_complete: false, candle_cursor: null, verification_cursor: "0",
        build_total: "0", build_first: null, build_last: null, build_verified: "0" }).where("instrument_id", "=", iid).execute();
      expect(await buildCoverageSummaryPage(upgradeDb, iid, 1)).toBe(false);
      expect(await upgradeDb.selectFrom("coverage_summaries").select(["build_complete", "candle_cursor", "build_total"])
        .where("instrument_id", "=", iid).executeTakeFirstOrThrow()).toMatchObject({ build_complete: false, candle_cursor: at(0), build_total: "1" });

      const tables = ["instruments", "candles", "candle_conflicts", "backfill_jobs", "backfill_plans", "backfill_plan_items", "collection_targets",
        "gap_verifications", "coverage_summaries", "instrument_watermarks", "candle_source_identity", "candle_insert_heads", "candle_insert_journal",
        "aggregation_targets", "aggregation_jobs", "aggregation_heads", "aggregated_candles", "aggregation_dirty", "aggregation_fences", "service_state"];
      expect(tables).toHaveLength(20);
      const preservedState = async () => {
        const state: Record<string, unknown> = {};
        for (const table of tables) {
          const added = table === "backfill_plans" ? ["workflow_version", "idempotency_key", "request_hash", "retry_of_plan_id"]
            : table === "backfill_plan_items" ? ["raw_ready", "aggregation_job_id", "aggregation_status", "aggregation_error"] : [];
          const result = await sql<{ rows: unknown }>`SELECT coalesce(jsonb_agg(saved ORDER BY saved::text),'[]'::jsonb) rows FROM (
            SELECT to_jsonb(t)-${added}::text[] saved
            FROM ${sql.table(table)} t
          ) s`.execute(upgradeDb);
          state[table] = result.rows[0]!.rows;
        }
        return state;
      };
      const before = await preservedState();
      const oldTargets = await upgradeDb.selectFrom("aggregation_targets").selectAll().where("instrument_id", "=", iid).orderBy("timeframe").execute();
      const oldLedger = await upgradeDb.selectFrom("kysely_migration").selectAll().orderBy("name").execute();
      const upgraded = await migrator.migrateToLatest();
      if (upgraded.error) throw new Error("009 upgrade failed", { cause: upgraded.error });
      // Migration itself must preserve all 20 legacy tables exactly, before
      // any runtime reconciliation is allowed to project the new live model.
      expect(await preservedState()).toEqual(before);
      expect(upgraded.results?.map((r) => r.migrationName)).toEqual(["009_history_pipeline", "010_history_plan_retries"]);
      expect(await upgradeDb.selectFrom("kysely_migration").selectAll().where("name", "not in", ["009_history_pipeline", "010_history_plan_retries"]).orderBy("name").execute()).toEqual(oldLedger);
      expect(await upgradeDb.selectFrom("backfill_plans").select(["workflow_version", "idempotency_key", "request_hash"])
        .where("id", "=", plan.id).executeTakeFirstOrThrow()).toEqual({ workflow_version: 0, idempotency_key: null, request_hash: null });
      expect(await upgradeDb.selectFrom("backfill_plan_items").select(["job_id", "raw_ready", "aggregation_job_id", "aggregation_status", "aggregation_error"])
        .where("plan_id", "=", plan.id).executeTakeFirstOrThrow()).toEqual({ job_id: raw.id, raw_ready: false, aggregation_job_id: null, aggregation_status: "waiting_raw", aggregation_error: null });

      const errors: unknown[] = [];
      const startup = new AggregationWorker(upgradeDb, aggLimits, () => FROM + 32 * 86400, (error) => errors.push(error));
      const startupStartedAt = Date.now();
      try { expect(await startup.pollOnce(4)).toBe(0); } finally { await startup.stop(); }
      const startupStoppedAt = Date.now();
      expect(errors).toEqual([]);
      const afterStartup = await preservedState();
      for (const table of tables.filter((table) => table !== "aggregation_targets")) {
        expect(afterStartup[table], `${table} changed during startup`).toEqual(before[table]);
      }
      // The sole approved startup delta is the exact missing set of disabled
      // derived targets. Check every old row and every new row, not a masked
      // projection-table snapshot or only a count of enabled flags.
      const targets = await upgradeDb.selectFrom("aggregation_targets").selectAll().orderBy("timeframe").execute();
      const oldFrames = new Set(oldTargets.map((target) => target.timeframe));
      expect(targets.filter((target) => oldFrames.has(target.timeframe))).toEqual(oldTargets);
      const addedTargets = targets.filter((target) => !oldFrames.has(target.timeframe));
      expect(addedTargets.map((target) => target.timeframe)).toEqual(TIMEFRAMES.filter((tf) => !oldFrames.has(tf)).sort());
      expect(new Set(targets.map((target) => target.revision)).size).toBe(TIMEFRAMES.length);
      const oldMaxRevision = oldTargets.reduce((largest, target) => BigInt(target.revision) > largest ? BigInt(target.revision) : largest, 0n);
      for (const target of addedTargets) {
        expect(target).toEqual({ instrument_id: iid, timeframe: target.timeframe, enabled: false,
          revision: expect.stringMatching(/^[0-9]+$/) as string, updated_at: expect.any(Date) as Date });
        expect(BigInt(target.revision)).toBeGreaterThan(oldMaxRevision);
        expect(target.updated_at.getTime()).toBeGreaterThanOrEqual(startupStartedAt);
        expect(target.updated_at.getTime()).toBeLessThanOrEqual(startupStoppedAt);
      }
      expect((await getBackfillPlan(upgradeDb, plan.id))?.pipeline).toBeNull();
      expect(await upgradeDb.selectFrom("aggregation_jobs").select("id").execute()).toEqual([{ id: savedJob }]);
    } finally {
      await db?.destroy();
      try { if (created) await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root); }
      finally { await root.destroy(); }
    }
  });
});
