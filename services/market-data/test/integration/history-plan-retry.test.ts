import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { sql, type Kysely } from "kysely";
import { buildApp } from "../../src/app.js";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { TIMEFRAMES } from "../../src/aggregation/model.js";
import { ensureInstrument } from "../../src/storage/instruments.js";
import { insertCandles } from "../../src/storage/candles.js";
import { createBackfillPlan, getBackfillPlan, listBackfillPlanItems, retryFailedBackfillPlan, cancelBackfillPlan } from "../../src/ingest/plans.js";
import { DEFAULT_BACKFILL_ADMISSION_LIMITS, requestBackfill, runBackfillJobOnce } from "../../src/ingest/backfill.js";
import { BybitClient } from "../../src/ingest/bybit.js";
import { AdaptiveGate, DEFAULT_GATE_LIMITS } from "../../src/ingest/gate.js";
import { FakeClock } from "../../src/ingest/clock.js";

// Explicit TEST destination only, never the application's DATABASE_URL.
const url = process.env.HISTORY_PIPELINE_TEST_DATABASE_URL ?? process.env.TEST_DATABASE_URL;
const FROM = 1704067200;
const at = (n: number) => new Date((FROM + n * 60) * 1000);
const caller = "retry-fixture";
const authCaller = (key: string) => `api:${createHash("sha256").update(key).digest("hex")}`;

describe.skipIf(!url)("manual failed history plan retry", () => {
  const schema = `history_retry_${randomUUID().replaceAll("-", "")}`;
  let root: Kysely<MarketDataDB>, db: Kysely<MarketDataDB>;
  beforeAll(async () => {
    const destination = new URL(url!);
    if (!destination.pathname.endsWith("_test")) throw new Error("History retry requires an explicit test database");
    root = createDb(url!); await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root);
    destination.searchParams.set("options", `-c search_path=${schema}`); db = createDb(destination.toString());
    const migrated = await createMigrator(db, schema).migrateToLatest();
    if (migrated.error) throw new Error("Retry fixture migrations failed", { cause: migrated.error });
  });
  beforeEach(async () => {
    await sql`TRUNCATE backfill_plans,backfill_jobs,aggregation_jobs,aggregation_targets,aggregation_heads,aggregated_candles,
      aggregation_dirty,instruments CASCADE`.execute(db);
  });
  afterAll(async () => {
    await db?.destroy();
    if (root) { await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root); await root.destroy(); }
  });
  async function instrument(saved = true) {
    const id = await ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: `RETRY${randomUUID().replaceAll("-", "")}USDT` });
    if (saved) await insertCandles(db, id, [0, 1].map((n) => ({ openTime: at(n), open: "1", high: "2", low: "0.5", close: "1.5", volume: "1", quoteTurnover: "1.5" })));
    return id;
  }
  const plan = (ids: number[], requestedBy = caller) => createBackfillPlan(db, { instrumentIds: ids, fromTs: at(0), toTs: at(1), requestedBy, idempotencyKey: randomUUID() });
  const mark = (id: number, status: "failed" | "done" | "cancelled", error: string | null = null) => db.updateTable("aggregation_jobs")
    .set({ status, error, lease_token: null, lease_until: null }).where("instrument_id", "=", id).execute();

  it("retries exactly two failed HTF instruments once, preserving healthy rows and original evidence", async () => {
    const ids = [await instrument(), await instrument(), await instrument()];
    const parent = await plan(ids); await mark(ids[0]!, "failed", "first exact error"); await mark(ids[1]!, "failed", "second exact error"); await mark(ids[2]!, "done");
    const before = {
      plan: await db.selectFrom("backfill_plans").selectAll().where("id", "=", parent).executeTakeFirstOrThrow(),
      items: await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", parent).orderBy("instrument_id").execute(),
      jobs: await db.selectFrom("aggregation_jobs").selectAll().orderBy("id").execute(),
      targets: await db.selectFrom("aggregation_targets").selectAll().orderBy("instrument_id").orderBy("timeframe").execute(),
    };
    expect(await getBackfillPlan(db, parent)).toMatchObject({ status: "completed", retryEligible: true, failedInstruments: 2, retryPlanId: null });
    const results = await Promise.all([retryFailedBackfillPlan(db, parent, caller), retryFailedBackfillPlan(db, parent, caller)]);
    expect(results[0].planId).toBe(results[1].planId); expect(results.filter((v) => v.created)).toHaveLength(1);
    const child = results[0].planId;
    expect(await getBackfillPlan(db, child)).toMatchObject({ retryOfPlanId: parent, fromTs: at(0), toTs: at(1), counts: { total: 2 }, pipeline: { raw: { done: 2 } } });
    expect((await listBackfillPlanItems(db, child)).items.map((item) => item.instrumentId)).toEqual(ids.slice(0, 2));
    expect(await db.selectFrom("backfill_jobs").selectAll().execute()).toEqual([]);
    expect(await db.selectFrom("backfill_plans").selectAll().where("id", "=", parent).executeTakeFirstOrThrow()).toEqual(before.plan);
    expect(await db.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", parent).orderBy("instrument_id").execute()).toEqual(before.items);
    expect(await db.selectFrom("aggregation_jobs").selectAll().where("id", "in", before.jobs.map((job) => job.id)).orderBy("id").execute()).toEqual(before.jobs);
    expect(await db.selectFrom("aggregation_targets").selectAll().orderBy("instrument_id").orderBy("timeframe").execute()).toEqual(before.targets);
    const newJobs = await db.selectFrom("aggregation_jobs").selectAll().where("id", "not in", before.jobs.map((job) => job.id)).execute();
    expect(newJobs).toHaveLength(2); expect(newJobs.every((job) => JSON.stringify(job.timeframes) === JSON.stringify(TIMEFRAMES))).toBe(true);
    expect(await getBackfillPlan(db, parent)).toMatchObject({ retryEligible: false, retryPlanId: child, pipeline: { status: "failed" } });
  });

  it("does not retry dispatch-completed plans while HTF is outstanding, or cancelled/healthy/legacy plans", async () => {
    const a = await instrument(), b = await instrument(); const parent = await plan([a, b]); await mark(a, "failed", "retained");
    expect(await getBackfillPlan(db, parent)).toMatchObject({ status: "completed", pipeline: { status: "running" }, retryEligible: false });
    await expect(retryFailedBackfillPlan(db, parent, caller)).rejects.toMatchObject({ code: "retry_not_available", statusCode: 409 });
    await mark(b, "cancelled"); expect(await getBackfillPlan(db, parent)).toMatchObject({ failedInstruments: 1, retryEligible: true });
    const accepted = await retryFailedBackfillPlan(db, parent, caller); expect((await listBackfillPlanItems(db, accepted.planId)).items.map((item) => item.instrumentId)).toEqual([a]);
    await cancelBackfillPlan(db, accepted.planId);
    await expect(retryFailedBackfillPlan(db, accepted.planId, caller)).rejects.toMatchObject({ code: "retry_not_available" });
    expect(await retryFailedBackfillPlan(db, parent, caller)).toEqual({ planId: accepted.planId, created: false });
    await cancelBackfillPlan(db, parent);
    expect(await retryFailedBackfillPlan(db, parent, caller)).toEqual({ planId: accepted.planId, created: false });
    const healthy = await plan([await instrument()]);
    await db.updateTable("aggregation_jobs").set({ status: "done" }).where("id", "=", (await listBackfillPlanItems(db, healthy)).items[0]!.aggregationJobId!).execute();
    await expect(retryFailedBackfillPlan(db, healthy, caller)).rejects.toMatchObject({ code: "retry_not_available" });
    const legacy = await db.insertInto("backfill_plans").values({ from_ts: at(0), to_ts: at(1), status: "completed", requested_by: caller }).returning("id").executeTakeFirstOrThrow();
    await expect(retryFailedBackfillPlan(db, legacy.id, caller)).rejects.toMatchObject({ code: "retry_not_available" });
  });

  it("uses normal only-missing raw admission and cancels only the retry's shared interest", async () => {
    const iid = await instrument(false); const parent = await plan([iid]);
    const old = (await listBackfillPlanItems(db, parent)).items[0]!.rawJobId!;
    await db.updateTable("backfill_jobs").set({ status: "failed", error: "original raw failure" }).where("id", "=", old).execute();
    await insertCandles(db, iid, [{ openTime: at(0), open: "1", high: "2", low: "0.5", close: "1.5", volume: "1", quoteTurnover: "1.5" }]);
    const original = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", old).executeTakeFirstOrThrow();
    const direct = await requestBackfill(db, { instrumentId: iid, fromTs: at(0), toTs: at(1), requestedBy: "other-direct" }, { ...DEFAULT_BACKFILL_ADMISSION_LIMITS, maxWorkMinutes: 1 });
    const child = await retryFailedBackfillPlan(db, parent, caller, { ...DEFAULT_BACKFILL_ADMISSION_LIMITS, maxWorkMinutes: 1 });
    expect((await listBackfillPlanItems(db, child.planId)).items[0]).toMatchObject({ rawJobId: direct, rawStatus: "queued", htfStatus: "waiting_raw" });
    await cancelBackfillPlan(db, child.planId);
    expect(await db.selectFrom("backfill_jobs").selectAll().where("id", "=", old).executeTakeFirstOrThrow()).toEqual(original);
    expect(await db.selectFrom("backfill_jobs").select(["status", "requested_by"]).where("id", "=", direct).executeTakeFirstOrThrow()).toEqual({ status: "queued", requested_by: ["other-direct"] });
  });

  it("creates a grandchild only from a failed retry while root lost-ACK repeats still return its child", async () => {
    const iid = await instrument(); const parent = await plan([iid]); await mark(iid, "failed", "parent error");
    const child = await retryFailedBackfillPlan(db, parent, caller);
    const link = (await listBackfillPlanItems(db, child.planId)).items[0]!.aggregationJobId!;
    await db.updateTable("aggregation_jobs").set({ status: "failed", error: "retry error" }).where("id", "=", link).execute();
    const grandchild = await retryFailedBackfillPlan(db, child.planId, caller);
    expect(grandchild.created).toBe(true); expect(grandchild.planId).not.toBe(child.planId);
    expect(await getBackfillPlan(db, grandchild.planId)).toMatchObject({ retryOfPlanId: child.planId });
    expect(await retryFailedBackfillPlan(db, parent, caller)).toEqual({ planId: child.planId, created: false });
    expect(await db.selectFrom("aggregation_jobs").select("error").where("id", "=", link).executeTakeFirstOrThrow()).toEqual({ error: "retry error" });
  });

  it("fetches only the missing raw minute for a raw-failed retry without modifying the failed job", async () => {
    const iid = await instrument(false); const parent = await plan([iid]);
    const originalId = (await listBackfillPlanItems(db, parent)).items[0]!.rawJobId!;
    await db.updateTable("backfill_jobs").set({ status: "failed", error: "original partial raw error", checkpoint_ts: at(0) }).where("id", "=", originalId).execute();
    await insertCandles(db, iid, [{ openTime: at(0), open: "1", high: "2", low: "0.5", close: "1.5", volume: "1", quoteTurnover: "1.5" }]);
    const original = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", originalId).executeTakeFirstOrThrow();
    const child = await retryFailedBackfillPlan(db, parent, caller, { ...DEFAULT_BACKFILL_ADMISSION_LIMITS, maxWorkMinutes: 1 });
    const raw = (await listBackfillPlanItems(db, child.planId)).items[0]!.rawJobId!;
    expect(raw).not.toBe(originalId);
    let calls = 0;
    const clock = new FakeClock((FROM + 600) * 1000);
    const client = new BybitClient({ fetch: (url) => {
      calls++; const query = new URL(url).searchParams;
      expect(query.get("start")).toBe(String((FROM + 60) * 1000));
      expect(query.get("end")).toBe(String((FROM + 60) * 1000));
      return Promise.resolve({ status: 200, headers: new Map(), bodyText: JSON.stringify({ retCode: 0,
        result: { list: [[String((FROM + 60) * 1000), "1", "2", "0.5", "1.5", "1", "1.5"]] } }) });
    } }, new AdaptiveGate({ ...DEFAULT_GATE_LIMITS, initialIntervalMs: 1, minIntervalMs: 1 }, clock), clock);
    try { expect(await runBackfillJobOnce({ db, client })).toBe(true); }
    finally { client.close(); }
    expect(calls).toBe(1);
    expect(await db.selectFrom("backfill_jobs").selectAll().where("id", "=", originalId).executeTakeFirstOrThrow()).toEqual(original);
    expect(await db.selectFrom("backfill_jobs").select("status").where("id", "=", raw).executeTakeFirstOrThrow()).toEqual({ status: "done" });
  });

  it.each(["cancel-first", "retry-first"] as const)("serializes native parent row locking in %s order", async (order) => {
    const iid = await instrument(); const parent = await plan([iid]); await mark(iid, "failed", "retained cancellation race evidence");
    let unlock!: () => void, acquired!: () => void;
    const hold = new Promise<void>((resolve) => { unlock = resolve; });
    const locked = new Promise<void>((resolve) => { acquired = resolve; });
    let intercepted = false, parentQuery: unknown;
    const gated = db.withPlugin({ transformQuery: ({ node, queryId }) => {
      if (!intercepted && node.kind === "SelectQueryNode" && node.endModifiers?.some((modifier) => modifier.modifier === "ForUpdate")
        && JSON.stringify(node.from).includes("backfill_plans")) {
        intercepted = true; parentQuery = queryId;
      }
      return node;
    }, transformResult: async ({ result, queryId }) => {
      if (queryId === parentQuery) { parentQuery = undefined; acquired(); await hold; }
      return result;
    } });
    // The first operation demonstrably owns the actual FOR UPDATE row lock
    // before the second starts; no sleep or assumption about driver scheduling.
    const first = order === "cancel-first" ? cancelBackfillPlan(gated, parent).then(() => null) : retryFailedBackfillPlan(gated, parent, caller);
    await locked;
    if (order === "cancel-first") {
      const second = retryFailedBackfillPlan(db, parent, caller).then((value) => ({ value }), (error: unknown) => ({ error }));
      unlock(); await first;
      expect(await second).toMatchObject({ error: { code: "retry_not_available", statusCode: 409 } });
      expect(await db.selectFrom("backfill_plans").select("id").where("retry_of_plan_id", "=", parent).execute()).toEqual([]);
    } else {
      const second = cancelBackfillPlan(db, parent); unlock();
      const child = await first; await second;
      expect(child).not.toBeNull();
      expect(await getBackfillPlan(db, parent)).toMatchObject({ status: "cancelled", retryPlanId: child!.planId });
      expect(await getBackfillPlan(db, child!.planId)).toMatchObject({ status: "completed", retryOfPlanId: parent, pipeline: { status: "running" } });
      const items = (await listBackfillPlanItems(db, child!.planId)).items;
      expect(items).toHaveLength(1); expect(items[0]).toMatchObject({ rawStatus: "done", htfStatus: "queued" });
      expect(await retryFailedBackfillPlan(db, parent, caller)).toEqual({ planId: child!.planId, created: false });
    }
  });

  it("returns the committed child after post-commit dispatch throws and loses the ACK", async () => {
    const iid = await instrument(); const parent = await plan([iid]); await mark(iid, "failed", "original evidence after dispatch error");
    let failedDispatch = false;
    const interrupted = db.withPlugin({ transformQuery: ({ node }) => {
      if (!failedDispatch && node.kind === "SelectQueryNode" && JSON.stringify(node.from).includes("backfill_plan_items")) {
        failedDispatch = true; throw new Error("simulated post-commit dispatch ACK loss");
      }
      return node;
    }, transformResult: ({ result }) => Promise.resolve(result) });
    await expect(retryFailedBackfillPlan(interrupted, parent, caller)).rejects.toThrow("simulated post-commit dispatch ACK loss");
    expect(failedDispatch).toBe(true);
    const accepted = await db.selectFrom("backfill_plans").selectAll().where("retry_of_plan_id", "=", parent).executeTakeFirstOrThrow();
    expect((await listBackfillPlanItems(db, accepted.id)).items[0]).toMatchObject({ rawStatus: "done", htfStatus: "pending", aggregationJobId: null });
    expect(await retryFailedBackfillPlan(db, parent, caller)).toEqual({ planId: accepted.id, created: false });
    expect(await db.selectFrom("backfill_plans").select("id").where("retry_of_plan_id", "=", parent).execute()).toEqual([{ id: accepted.id }]);
    expect((await listBackfillPlanItems(db, accepted.id)).items[0]).toMatchObject({ rawStatus: "done", htfStatus: "queued" });
  });

  it("preserves route auth, response links and natural idempotency across transport request IDs", async () => {
    const iid = await instrument(); const parent = await plan([iid], authCaller("owner-key")); await mark(iid, "failed", "route error");
    const app = await buildApp({ db, apiKeys: ["owner-key", "other-key"], openApiEnabled: true });
    try {
      const path = `/v1/backfill-plans/${parent}/retry-failed`;
      expect((await app.inject({ method: "POST", url: path, payload: {} })).statusCode).toBe(401);
      expect((await app.inject({ method: "POST", url: path, headers: { "x-api-key": "other-key" }, payload: {} })).statusCode).toBe(403);
      const responses = await Promise.all(["transport-A", "transport-B"].map((id) => app.inject({ method: "POST", url: path, headers: { "x-api-key": "owner-key", "x-request-id": id }, payload: {} })));
      expect(responses.map((r) => r.statusCode)).toEqual([202, 202]);
      const bodies = responses.map((r) => r.json<{ plan: { id: number; retryOfPlanId: number; retryEligible: boolean; failedInstruments: number }; created: boolean }>());
      expect(bodies[0]!.plan.id).toBe(bodies[1]!.plan.id); expect(bodies.filter((r) => r.created)).toHaveLength(1);
      expect(bodies[0]!.plan).toMatchObject({ retryOfPlanId: parent, retryEligible: false, failedInstruments: 0 });
      const saved = await app.inject({ method: "GET", url: `/v1/backfill-plans/${parent}`, headers: { "x-api-key": "owner-key" } });
      expect(saved.json()).toMatchObject({ plan: { retryPlanId: bodies[0]!.plan.id, retryEligible: false, failedInstruments: 1 } });
      // Fastify strips unknown body properties; they cannot change the
      // server-selected subset or mint a second retry demand.
      const repeated = await app.inject({ method: "POST", url: path, headers: { "x-api-key": "owner-key" }, payload: { instrumentIds: [iid] } });
      expect(repeated.statusCode).toBe(202); expect(repeated.json()).toMatchObject({ created: false, plan: { id: bodies[0]!.plan.id } });
    } finally { await app.close(); }
  });
});
