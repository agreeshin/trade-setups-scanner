import { createHash } from "node:crypto";
import { sql, type Kysely, type Selectable } from "kysely";
import type { BackfillPlansTable, MarketDataDB } from "../db/schema.js";
import { TIMEFRAMES } from "../aggregation/model.js";
import { AggregationError, createAggregationJob, DEFAULT_AGGREGATION_LIMITS, type AggregationLimits } from "../aggregation/storage.js";
import {
  BackfillAdmissionError, DEFAULT_BACKFILL_ADMISSION_LIMITS,
  cancelBackfillRequest, missingBackfillMinutes, requestBackfill, type BackfillAdmissionLimits,
} from "./backfill.js";

export interface BackfillPlanRequest {
  instrumentIds: number[];
  fromTs: Date;
  toTs: Date;
  requestedBy: string;
  /** Reuse for transport retries only; a new intentional demand uses a new key. */
  idempotencyKey?: string;
}
export class BackfillPlanConflict extends Error {}
export class BackfillPlanRetryError extends Error {
  constructor(readonly code: string, readonly statusCode: 403 | 404 | 409) { super(code); }
}
export interface BackfillPlanCounts { total: number; pending: number; enqueued: number; failed: number; cancelled: number }
export const RAW_PHASE_STATUSES = ["pending", "throttled", "queued", "running", "cancel_requested", "done", "failed", "cancelled"] as const;
export const HTF_PHASE_STATUSES = ["waiting_raw", "pending", "throttled", "queued", "running", "done", "failed", "cancelled"] as const;
type RawStatus = typeof RAW_PHASE_STATUSES[number];
type HtfStatus = typeof HTF_PHASE_STATUSES[number];
export interface BackfillPipeline {
  version: 1;
  status: "pending" | "running" | "done" | "failed" | "cancelled";
  totalInstruments: number;
  completedInstruments: number;
  timeframes: readonly string[];
  raw: Record<RawStatus, number>;
  htf: Record<HtfStatus, number>;
}
export interface BackfillPlan {
  id: number; fromTs: Date; toTs: Date; status: string; requestedBy: string;
  createdAt: Date; updatedAt: Date; counts: BackfillPlanCounts; activeJobs: number;
  pipeline: BackfillPipeline | null;
  retryOfPlanId: number | null;
  retryPlanId: number | null;
  retryEligible: boolean;
  failedInstruments: number;
}
type PlanRow = Selectable<BackfillPlansTable>;
const PAGE = 64;
const owner = (plan: PlanRow) => plan.workflow_version === 1 ? `${plan.requested_by}:plan:${plan.id}` : plan.requested_by;

export async function createBackfillPlan(
  db: Kysely<MarketDataDB>, request: BackfillPlanRequest,
  limits = DEFAULT_BACKFILL_ADMISSION_LIMITS, aggregationLimits = DEFAULT_AGGREGATION_LIMITS,
): Promise<number> {
  const unique = [...new Set(request.instrumentIds)].sort((a, b) => a - b);
  if (!unique.length || unique.length > 1000) throw new Error("A history plan requires 1..1000 instruments");
  const hash = createHash("sha256").update(JSON.stringify([unique, request.fromTs.toISOString(), request.toTs.toISOString()])).digest("hex");
  const planId = await db.transaction().execute(async (tx) => {
    // The same short lock also serializes raw interests/admission. No source
    // scan is performed here, and no process-wide request cache is retained.
    await sql`SELECT pg_advisory_xact_lock(72423413)`.execute(tx);
    if (request.idempotencyKey !== undefined) {
      if (!request.idempotencyKey.length || request.idempotencyKey.length > 128) throw new Error("Invalid history plan idempotency key");
      const previous = await tx.selectFrom("backfill_plans").selectAll()
        .where("requested_by", "=", request.requestedBy).where("idempotency_key", "=", request.idempotencyKey).executeTakeFirst();
      if (previous) {
        if (previous.request_hash !== hash) throw new BackfillPlanConflict("idempotency_conflict");
        return previous.id;
      }
    }
    const plan = await tx.insertInto("backfill_plans").values({
      from_ts: request.fromTs, to_ts: request.toTs, status: "active", requested_by: request.requestedBy,
      workflow_version: 1, idempotency_key: request.idempotencyKey ?? null, request_hash: hash,
    }).returning("id").executeTakeFirstOrThrow();
    await tx.insertInto("backfill_plan_items").values(unique.map((instrumentId) => ({
      plan_id: plan.id, instrument_id: instrumentId, status: "pending" as const,
    }))).execute();
    return plan.id;
  });
  await topUpBackfillPlans(db, limits, planId, aggregationLimits);
  return planId;
}

/** An explicit new demand, never a reset of the original failed links/jobs.
 * The parent row and unique FK serialize even callers with different request
 * IDs. Admission remains outside this short metadata transaction. */
export async function retryFailedBackfillPlan(
  db: Kysely<MarketDataDB>, parentId: number, requestedBy: string,
  limits = DEFAULT_BACKFILL_ADMISSION_LIMITS, aggregationLimits = DEFAULT_AGGREGATION_LIMITS,
): Promise<{ planId: number; created: boolean }> {
  const result = await db.transaction().execute(async (tx) => {
    const parent = await tx.selectFrom("backfill_plans").selectAll().where("id", "=", parentId).forUpdate().executeTakeFirst();
    if (!parent) throw new BackfillPlanRetryError("plan_not_found", 404);
    if (parent.requested_by !== requestedBy) throw new BackfillPlanRetryError("plan_forbidden", 403);
    // Return the accepted child before current eligibility: its completion or
    // cancellation, or a lost ACK, must never create another retry set.
    const accepted = await tx.selectFrom("backfill_plans").select("id").where("retry_of_plan_id", "=", parentId).executeTakeFirst();
    if (accepted) return { planId: accepted.id, created: false };
    const state = await getBackfillPlan(tx, parentId);
    if (!state?.retryEligible) throw new BackfillPlanRetryError("retry_not_available", 409);
    const projected = await sql<ItemState>`SELECT * FROM (${itemStates()}) s WHERE plan_id=${parentId} ORDER BY instrument_id`.execute(tx);
    const failed = projected.rows.filter((item) => item.raw_status !== "cancelled" && item.htf_status !== "cancelled"
      && (item.raw_status === "failed" || item.htf_status === "failed"));
    if (!failed.length || failed.length > 1000) throw new Error("Invalid failed history instrument set");
    const hasRawWork = failed.some((item) => item.raw_status !== "done");
    const child = await tx.insertInto("backfill_plans").values({
      from_ts: parent.from_ts, to_ts: parent.to_ts, status: hasRawWork ? "active" : "completed", requested_by: requestedBy,
      workflow_version: 1, retry_of_plan_id: parentId, idempotency_key: null,
      request_hash: createHash("sha256").update(JSON.stringify([failed.map((item) => item.instrument_id), parent.from_ts.toISOString(), parent.to_ts.toISOString()])).digest("hex"),
    }).returning("id").executeTakeFirstOrThrow();
    await tx.insertInto("backfill_plan_items").values(failed.map((item) => ({
      plan_id: child.id, instrument_id: item.instrument_id,
      // HTF-only failures reuse the proven saved raw stage, with no new raw
      // interest/refetch. Raw failures use the ordinary only-missing planner.
      status: item.raw_status === "done" ? "enqueued" as const : "pending" as const,
      raw_ready: item.raw_status === "done", aggregation_status: item.raw_status === "done" ? "pending" as const : "waiting_raw" as const,
    }))).execute();
    return { planId: child.id, created: true };
  });
  await topUpBackfillPlans(db, limits, result.planId, aggregationLimits);
  return result;
}

/** One bounded dispatch page; pending items remain durable and rotate fairly
 * after resource refusals. This function never fetches from the exchange. */
export async function topUpBackfillPlans(
  db: Kysely<MarketDataDB>, limits: BackfillAdmissionLimits = DEFAULT_BACKFILL_ADMISSION_LIMITS,
  onlyPlanId?: number, aggregationLimits: AggregationLimits = DEFAULT_AGGREGATION_LIMITS,
): Promise<{ enqueued: number; failed: number }> {
  let query = db.selectFrom("backfill_plan_items as i").innerJoin("backfill_plans as p", "p.id", "i.plan_id")
    .select(["i.plan_id", "i.instrument_id"]).where("p.status", "=", "active").where("i.status", "=", "pending")
    .orderBy("i.updated_at").orderBy("i.plan_id").orderBy("i.instrument_id").limit(PAGE);
  if (onlyPlanId !== undefined) query = query.where("p.id", "=", onlyPlanId);
  const candidates = await query.execute();
  let enqueued = 0, failed = 0;
  for (const candidate of candidates) {
    const outcome = await db.transaction().execute(async (tx) => {
      const plan = await tx.selectFrom("backfill_plans").selectAll().where("id", "=", candidate.plan_id).forUpdate().executeTakeFirstOrThrow();
      if (plan.status !== "active") return "skipped";
      const item = await tx.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", plan.id)
        .where("instrument_id", "=", candidate.instrument_id).forUpdate().executeTakeFirstOrThrow();
      if (item.status !== "pending") return "skipped";
      let jobId: number | null = null, ready: boolean;
      try {
        // Covered-only instruments bypass raw work/queue reservations entirely.
        // Long saved ranges must not fail a raw span-based work admission.
        const workMinutes = await missingBackfillMinutes(tx, item.instrument_id, plan.from_ts, plan.to_ts);
        ready = plan.workflow_version === 1 && workMinutes === 0;
        if (!ready) jobId = await requestBackfill(tx, {
          instrumentId: item.instrument_id, fromTs: plan.from_ts, toTs: plan.to_ts, requestedBy: owner(plan),
        }, limits, workMinutes);
      } catch (error) {
        if (!(error instanceof BackfillAdmissionError)) throw error;
        const permanent = error.resource === "work_minutes";
        await tx.updateTable("backfill_plan_items").set({ status: permanent ? "failed" : "pending",
          error: `${error.resource}_exceeded:${error.requested}:${error.limit}`, updated_at: new Date(),
        }).where("plan_id", "=", plan.id).where("instrument_id", "=", item.instrument_id).execute();
        return permanent ? "failed" : "waiting";
      }
      await tx.updateTable("backfill_plan_items").set({ status: "enqueued", job_id: jobId, raw_ready: ready, error: null,
        aggregation_status: ready ? "pending" : "waiting_raw", updated_at: new Date(),
      }).where("plan_id", "=", plan.id).where("instrument_id", "=", item.instrument_id).execute();
      return "enqueued";
    });
    if (outcome === "enqueued") enqueued++;
    if (outcome === "failed") failed++;
  }
  for (const id of new Set(candidates.map((c) => c.plan_id))) await finalizeDrainedPlan(db, id);
  await advanceBackfillPlanAggregations(db, aggregationLimits, onlyPlanId);
  return { enqueued, failed };
}

/** Link each ready instrument immediately, independently of other raw jobs.
 * Job creation + item linkage share the cancellation transaction and admission
 * lock; the deterministic key is also safe after an uncertain commit/ACK. */
export async function advanceBackfillPlanAggregations(
  db: Kysely<MarketDataDB>, limits = DEFAULT_AGGREGATION_LIMITS, onlyPlanId?: number,
): Promise<void> {
  let query = db.selectFrom("backfill_plan_items as i").innerJoin("backfill_plans as p", "p.id", "i.plan_id")
    .leftJoin("backfill_jobs as r", "r.id", "i.job_id").select(["i.plan_id", "i.instrument_id"])
    .where("p.workflow_version", "=", 1).where("p.status", "!=", "cancelled").where("i.status", "=", "enqueued")
    .where("i.aggregation_job_id", "is", null).where("i.aggregation_status", "in", ["waiting_raw", "pending", "throttled"])
    .where((eb) => eb.or([eb("i.raw_ready", "=", true), eb("r.status", "=", "done")]))
    .orderBy("i.updated_at").orderBy("i.plan_id").orderBy("i.instrument_id").limit(PAGE);
  if (onlyPlanId !== undefined) query = query.where("p.id", "=", onlyPlanId);
  for (const candidate of await query.execute()) await db.transaction().execute(async (tx) => {
    const plan = await tx.selectFrom("backfill_plans").selectAll().where("id", "=", candidate.plan_id).forUpdate().executeTakeFirstOrThrow();
    if (plan.status === "cancelled" || plan.workflow_version !== 1) return;
    const item = await tx.selectFrom("backfill_plan_items").selectAll().where("plan_id", "=", plan.id)
      .where("instrument_id", "=", candidate.instrument_id).forUpdate().executeTakeFirstOrThrow();
    if (item.aggregation_job_id !== null || item.status !== "enqueued") return;
    let jobId: string;
    try {
      const job = await createAggregationJob(tx, { instrumentId: item.instrument_id, timeframes: [...TIMEFRAMES],
        fromUnix: plan.from_ts.getTime() / 1000, toUnix: plan.to_ts.getTime() / 1000 + 60,
        idempotencyKey: `backfill-plan:${plan.id}:instrument:${item.instrument_id}:all-v1`,
      }, limits);
      jobId = job.id;
    } catch (error) {
      if (!(error instanceof AggregationError)) throw error;
      await tx.updateTable("backfill_plan_items").set({ raw_ready: true,
        aggregation_status: error.statusCode === 429 ? "throttled" : "failed",
        aggregation_error: error.code, updated_at: new Date(),
      }).where("plan_id", "=", plan.id).where("instrument_id", "=", item.instrument_id).execute();
      return;
    }
    await tx.updateTable("backfill_plan_items").set({ raw_ready: true, aggregation_job_id: jobId,
      aggregation_status: "pending", aggregation_error: null, updated_at: new Date(),
    }).where("plan_id", "=", plan.id).where("instrument_id", "=", item.instrument_id).execute();
  });
}

export async function cancelBackfillPlan(db: Kysely<MarketDataDB>, planId: number): Promise<boolean> {
  return db.transaction().execute(async (tx) => {
    const plan = await tx.selectFrom("backfill_plans").selectAll().where("id", "=", planId).forUpdate().executeTakeFirst();
    if (!plan) return false;
    await tx.updateTable("backfill_plans").set({ status: "cancelled", updated_at: new Date() }).where("id", "=", planId).execute();
    await tx.updateTable("backfill_plan_items").set({ status: "cancelled", updated_at: new Date() })
      .where("plan_id", "=", planId).where("status", "=", "pending").execute();
    // At most 1000 compact links; no market payload or long-lived RAM owner.
    // Match canonical multi-instrument writers before visiting child fences.
    const items = await tx.selectFrom("backfill_plan_items").select(["job_id", "aggregation_job_id"])
      .where("plan_id", "=", planId).orderBy("instrument_id", "asc").execute();
    for (const item of items) {
      if (item.job_id !== null) await cancelBackfillRequest(tx, item.job_id, owner(plan));
      if (plan.workflow_version === 1 && item.aggregation_job_id !== null) {
        // Children have a unique per-plan demand: never cancel another plan's
        // child or a live/repair job, even if their instrument/range overlaps.
        await tx.updateTable("aggregation_jobs").set({ status: "cancelled", lease_token: null, lease_until: null, updated_at: new Date() })
          .where("id", "=", item.aggregation_job_id).where("kind", "=", "history").where("status", "in", ["queued", "running"]).execute();
        await tx.deleteFrom("aggregation_fences").where("job_id", "=", item.aggregation_job_id).execute();
      }
    }
    return true;
  });
}

interface ItemState {
  plan_id: number; instrument_id: number; dispatch_status: string; job_id: number | null; aggregation_job_id: string | null;
  raw_status: RawStatus; htf_status: HtfStatus; raw_error: string | null; htf_error: string | null;
  cursor_unix: string | null;
  raw_job_status: string | null;
}
// One saved-state projection for both summaries and paginated details. No last-N
// job listing, request-time source scan, or browser-owned workflow state.
const itemStates = () => sql<ItemState>`WITH raw AS (
  SELECT i.*,p.status plan_status,p.workflow_version,r.status raw_job_status,r.error raw_job_error,
    a.status aggregate_job_status,a.error aggregate_job_error,a.cursor_unix,
    CASE WHEN i.raw_ready OR r.status='done' THEN 'done'
      WHEN i.status='failed' OR r.status='failed' THEN 'failed'
      WHEN p.status='cancelled' OR i.status='cancelled' OR r.status='cancelled' THEN 'cancelled'
      WHEN r.status IS NOT NULL THEN r.status
      WHEN i.error IS NOT NULL THEN 'throttled' ELSE 'pending' END raw_status
  FROM backfill_plan_items i JOIN backfill_plans p ON p.id=i.plan_id
    LEFT JOIN backfill_jobs r ON r.id=i.job_id LEFT JOIN aggregation_jobs a ON a.id=i.aggregation_job_id
) SELECT plan_id,instrument_id,status dispatch_status,job_id,aggregation_job_id,raw_status,
  CASE WHEN aggregate_job_status='queued' AND aggregate_job_error IS NOT NULL THEN 'throttled'
    WHEN aggregate_job_status IS NOT NULL THEN aggregate_job_status
    WHEN plan_status='cancelled' OR raw_status='cancelled' THEN 'cancelled'
    WHEN raw_status='failed' THEN 'failed'
    WHEN raw_status<>'done' THEN 'waiting_raw'
    WHEN aggregation_status='waiting_raw' THEN 'pending' ELSE aggregation_status END htf_status,
  coalesce(raw_job_error,error) raw_error,
  coalesce(aggregate_job_error,aggregation_error,CASE WHEN raw_status='failed' THEN 'raw_failed' END) htf_error,cursor_unix,
  raw_job_status FROM raw`;

export async function listBackfillPlanItems(db: Kysely<MarketDataDB>, planId: number, afterInstrumentId = 0, limit = 100) {
  limit = Math.max(1, Math.min(limit, 200));
  const rows = await sql<ItemState>`SELECT * FROM (${itemStates()}) s WHERE plan_id=${planId} AND instrument_id>${afterInstrumentId}
    ORDER BY instrument_id LIMIT ${limit + 1}`.execute(db);
  const page = rows.rows.slice(0, limit);
  return { items: page.map((r) => ({ instrumentId: r.instrument_id, dispatchStatus: r.dispatch_status,
    rawStatus: r.raw_status, htfStatus: r.htf_status, rawJobId: r.job_id, aggregationJobId: r.aggregation_job_id,
    rawError: r.raw_error?.slice(0, 1000) ?? null, htfError: r.htf_error?.slice(0, 1000) ?? null,
    aggregationCursorUnix: r.cursor_unix === null ? null : Number(r.cursor_unix),
  })), nextAfterInstrumentId: rows.rows.length > limit ? page.at(-1)!.instrument_id : null };
}

export async function getBackfillPlan(db: Kysely<MarketDataDB>, id: number): Promise<BackfillPlan | null> {
  const rows = await db.selectFrom("backfill_plans").selectAll().where("id", "=", id).execute();
  return (await attachItemStats(db, rows))[0] ?? null;
}
export async function listBackfillPlans(db: Kysely<MarketDataDB>): Promise<BackfillPlan[]> {
  return attachItemStats(db, await db.selectFrom("backfill_plans").selectAll().orderBy("id", "desc").execute());
}
async function attachItemStats(db: Kysely<MarketDataDB>, plans: PlanRow[]): Promise<BackfillPlan[]> {
  if (!plans.length) return [];
  const retries = await db.selectFrom("backfill_plans").select(["id", "retry_of_plan_id"])
    .where("retry_of_plan_id", "in", plans.map((plan) => plan.id)).execute();
  const groups = await sql<{ plan_id: number; dispatch_status: keyof Omit<BackfillPlanCounts, "total">; raw_status: RawStatus; htf_status: HtfStatus; n: number; active: number }>`
    SELECT plan_id,dispatch_status,raw_status,htf_status,count(*)::int n,
      (count(*) FILTER (WHERE raw_job_status IN ('queued','running','cancel_requested')))::int active FROM (${itemStates()}) s
    WHERE plan_id IN (${sql.join(plans.map((p) => p.id))}) GROUP BY plan_id,dispatch_status,raw_status,htf_status`.execute(db);
  return plans.map((plan) => {
    const counts: BackfillPlanCounts = { total: 0, pending: 0, enqueued: 0, failed: 0, cancelled: 0 };
    const raw = Object.fromEntries(RAW_PHASE_STATUSES.map((s) => [s, 0])) as BackfillPipeline["raw"];
    const htf = Object.fromEntries(HTF_PHASE_STATUSES.map((s) => [s, 0])) as BackfillPipeline["htf"];
    let completedInstruments = 0, activeJobs = 0, failedInstruments = 0;
    for (const row of groups.rows.filter((r) => r.plan_id === plan.id)) {
      counts.total += row.n; counts[row.dispatch_status] += row.n; raw[row.raw_status] += row.n; htf[row.htf_status] += row.n;
      activeJobs += row.active;
      if (row.raw_status === "done" && row.htf_status === "done") completedInstruments += row.n;
      if (row.raw_status !== "cancelled" && row.htf_status !== "cancelled"
        && (row.raw_status === "failed" || row.htf_status === "failed")) failedInstruments += row.n;
    }
    const outstanding = htf.waiting_raw + htf.pending + htf.throttled + htf.queued + htf.running;
    const pipeline: BackfillPipeline | null = plan.workflow_version !== 1 ? null : {
      version: 1, status: plan.status === "cancelled" ? "cancelled" : completedInstruments === counts.total ? "done"
        : outstanding ? (counts.pending === counts.total ? "pending" : "running") : htf.failed ? "failed" : "cancelled",
      totalInstruments: counts.total, completedInstruments, timeframes: TIMEFRAMES, raw, htf,
    };
    const retryPlanId = retries.find((retry) => retry.retry_of_plan_id === plan.id)?.id ?? null;
    const rawOutstanding = raw.pending + raw.throttled + raw.queued + raw.running + raw.cancel_requested;
    return { id: plan.id, fromTs: plan.from_ts, toTs: plan.to_ts, status: plan.status, requestedBy: plan.requested_by,
      createdAt: plan.created_at, updatedAt: plan.updated_at, counts, activeJobs, pipeline,
      retryOfPlanId: plan.retry_of_plan_id, retryPlanId, failedInstruments,
      retryEligible: plan.status === "completed" && pipeline?.status === "failed" && failedInstruments > 0
        && outstanding === 0 && rawOutstanding === 0 && activeJobs === 0 && retryPlanId === null,
    };
  });
}
async function finalizeDrainedPlan(db: Kysely<MarketDataDB>, planId: number): Promise<void> {
  // Preserve the legacy meaning: raw dispatch finished, NOT raw/HTF complete.
  await sql`UPDATE backfill_plans SET status='completed',updated_at=now() WHERE id=${planId} AND status='active'
    AND NOT EXISTS(SELECT 1 FROM backfill_plan_items WHERE plan_id=${planId} AND status='pending')`.execute(db);
}
