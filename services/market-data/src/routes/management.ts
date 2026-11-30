import { createHash } from "node:crypto";
import { Type } from "@sinclair/typebox";
import type { FastifyInstance, FastifyRequest } from "fastify";
import { sql, type Selectable } from "kysely";
import type { BackfillJobsTable } from "../db/schema.js";
import { BackfillAdmissionError, cancelBackfillRequest, requestBackfill } from "../ingest/backfill.js";
import { BackfillPlanConflict, BackfillPlanRetryError, RAW_PHASE_STATUSES, HTF_PHASE_STATUSES, createBackfillPlan, cancelBackfillPlan, retryFailedBackfillPlan,
  getBackfillPlan, listBackfillPlanItems, listBackfillPlans, type BackfillPlan } from "../ingest/plans.js";
import { setCollectionTarget, setCollectionTargets } from "../ingest/continuous.js";
import { createGapRepairJobs, listGapRepairJobs } from "../ingest/gap-repairs.js";
import { ensureInstruments } from "../storage/instruments.js";
import type { V1RouteOptions } from "./v1.js";

const Id = Type.Integer({ minimum: 1, maximum: 2147483647 });
const Unix = Type.Integer({ minimum: 0, maximum: 253402300740, multipleOf: 60 });
const ErrorResponse = Type.Object({ error: Type.String() });
const ResourceLimitResponse = Type.Object({
  error: Type.String(),
  resource: Type.Union([Type.Literal("queue_jobs"), Type.Literal("work_minutes"), Type.Literal("database_bytes")]),
  requested: Type.Number(),
  limit: Type.Number(),
});
const Job = Type.Object({
  id: Id,
  instrumentId: Id,
  fromUnix: Type.Integer(),
  toUnix: Type.Integer(),
  status: Type.Union(["queued", "running", "done", "cancel_requested", "cancelled", "failed"].map((status) => Type.Literal(status))),
  checkpointUnix: Type.Union([Type.Integer(), Type.Null()]),
  error: Type.Union([Type.String(), Type.Null()]),
  createdAt: Type.String(),
  updatedAt: Type.String(),
  requestedByCaller: Type.Boolean(),
});
const JobCounts = Type.Object({
  queued: Type.Integer(),
  running: Type.Integer(),
  done: Type.Integer(),
  cancel_requested: Type.Integer(),
  cancelled: Type.Integer(),
  failed: Type.Integer(),
});
const Target = Type.Object({
  instrumentId: Id,
  enabled: Type.Boolean(),
  lastCollectedUnix: Type.Union([Type.Integer(), Type.Null()]),
  updatedAt: Type.String(),
});

function caller(request: FastifyRequest): string {
  // Stable per credential, without persisting the credential itself.
  return `api:${createHash("sha256").update(String(request.headers["x-api-key"])).digest("hex")}`;
}

function jobDto(row: Selectable<BackfillJobsTable>, requestedBy: string) {
  return {
    id: row.id,
    instrumentId: row.instrument_id,
    fromUnix: row.from_ts.getTime() / 1000,
    toUnix: row.to_ts.getTime() / 1000 + 60,
    status: row.status,
    checkpointUnix: row.checkpoint_ts ? row.checkpoint_ts.getTime() / 1000 : null,
    error: row.error?.slice(0, 1000) ?? null,
    createdAt: row.created_at.toISOString(),
    updatedAt: row.updated_at.toISOString(),
    // This flag authorizes the legacy per-job Cancel control, not every demand
    // sharing the credential. Plan-owned work is cancelled through its plan.
    requestedByCaller: row.requested_by.includes(requestedBy),
  };
}

const Plan = Type.Object({
  id: Id,
  retryOfPlanId: Type.Union([Id, Type.Null()]),
  retryPlanId: Type.Union([Id, Type.Null()]),
  retryEligible: Type.Boolean(),
  failedInstruments: Type.Integer({ minimum: 0, maximum: 1000 }),
  fromUnix: Type.Integer(),
  toUnix: Type.Integer(),
  status: Type.Union([Type.Literal("active"), Type.Literal("completed"), Type.Literal("cancelled")]),
  counts: Type.Object({ total: Type.Integer(), pending: Type.Integer(), enqueued: Type.Integer(), failed: Type.Integer(), cancelled: Type.Integer() }),
  activeJobs: Type.Integer(),
  pipeline: Type.Union([Type.Null(), Type.Object({
    version: Type.Literal(1),
    status: Type.Union(["pending", "running", "done", "failed", "cancelled"].map((s) => Type.Literal(s))),
    totalInstruments: Type.Integer(), completedInstruments: Type.Integer(),
    timeframes: Type.Array(Type.String(), { minItems: 11, maxItems: 11 }),
    raw: Type.Object(Object.fromEntries(RAW_PHASE_STATUSES.map((s) => [s, Type.Integer()]))),
    htf: Type.Object(Object.fromEntries(HTF_PHASE_STATUSES.map((s) => [s, Type.Integer()]))),
  })]),
  createdAt: Type.String(),
  updatedAt: Type.String(),
});

function planDto(plan: BackfillPlan) {
  return {
    id: plan.id,
    retryOfPlanId: plan.retryOfPlanId,
    retryPlanId: plan.retryPlanId,
    retryEligible: plan.retryEligible,
    failedInstruments: plan.failedInstruments,
    fromUnix: plan.fromTs.getTime() / 1000,
    toUnix: plan.toTs.getTime() / 1000 + 60,
    status: plan.status as "active" | "completed" | "cancelled",
    counts: plan.counts,
    activeJobs: plan.activeJobs,
    pipeline: plan.pipeline,
    createdAt: plan.createdAt.toISOString(),
    updatedAt: plan.updatedAt.toISOString(),
  };
}

export function registerManagementRoutes(app: FastifyInstance, { db, requireApiKey, backfillLimits, aggregationLimits, exchangeListing }: V1RouteOptions): void {
  app.get<{ Querystring: { limit?: number; beforeId?: number; instrumentId?: number } }>("/v1/backfill-jobs", {
    onRequest: [requireApiKey],
    schema: {
      querystring: Type.Object({ limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 200 })), beforeId: Type.Optional(Id), instrumentId: Type.Optional(Id) }),
      response: { 200: Type.Object({ jobs: Type.Array(Job), nextBeforeId: Type.Union([Id, Type.Null()]), counts: JobCounts }), 401: ErrorResponse },
    },
  }, async (request) => {
    const limit = request.query.limit ?? 50;
    let query = db.selectFrom("backfill_jobs").selectAll().orderBy("id", "desc").limit(limit + 1);
    if (request.query.beforeId !== undefined) query = query.where("id", "<", request.query.beforeId);
    if (request.query.instrumentId !== undefined) query = query.where("instrument_id", "=", request.query.instrumentId);
    const rows = await query.execute();
    const page = rows.slice(0, limit);
    const countRows = await db.selectFrom("backfill_jobs").select(["status", sql<number>`count(*)::int`.as("count")]).groupBy("status").execute();
    const counts = { queued: 0, running: 0, done: 0, cancel_requested: 0, cancelled: 0, failed: 0 };
    for (const row of countRows) {
      if (row.status in counts) counts[row.status] = Number(row.count);
    }
    return { jobs: page.map((row) => jobDto(row, caller(request))), nextBeforeId: rows.length > limit ? page.at(-1)!.id : null, counts };
  });

  app.get("/v1/instruments/listing", {
    onRequest: [requireApiKey],
    schema: {
      response: {
        200: Type.Object({ instruments: Type.Array(Type.Object({ id: Id, exchange: Type.String(), category: Type.String(), symbol: Type.String(), status: Type.String() })) }),
        401: ErrorResponse,
        502: ErrorResponse,
        503: ErrorResponse,
      },
    },
  }, async (request, reply) => {
    if (!exchangeListing) return reply.code(503).send({ error: "exchange_listing_unavailable" });
    let symbols: string[];
    try {
      symbols = await exchangeListing();
    } catch (error) {
      request.log.error(error, "exchange listing fetch failed");
      return reply.code(502).send({ error: "exchange_listing_failed" });
    }
    const rows = await ensureInstruments(db, { exchangeCode: "bybit", category: "linear" }, symbols);
    return { instruments: rows.map((row) => ({ id: row.id, exchange: "bybit", category: "linear", symbol: row.symbol, status: row.status })) };
  });

  app.post<{ Body: { instrumentId: number; fromUnix: number; toUnix: number } }>("/v1/backfill-jobs", {
    onRequest: [requireApiKey],
    schema: {
      body: Type.Object({ instrumentId: Id, fromUnix: Unix, toUnix: Unix }, { additionalProperties: false }),
      response: { 202: Type.Object({ job: Job }), 400: ErrorResponse, 401: ErrorResponse, 404: ErrorResponse, 429: ResourceLimitResponse },
    },
  }, async (request, reply) => {
    const { instrumentId, fromUnix, toUnix } = request.body;
    if (toUnix <= fromUnix || toUnix - fromUnix > 5 * 366 * 86400 || toUnix > Math.floor(Date.now() / 60000) * 60) {
      return reply.code(400).send({ error: "invalid_range: require closed minutes in [fromUnix,toUnix), maximum 1830 days" });
    }
    const instrument = await db.selectFrom("instruments").select("id").where("id", "=", instrumentId).executeTakeFirst();
    if (!instrument) return reply.code(404).send({ error: "instrument_not_found" });
    const requestedBy = caller(request);
    let id: number;
    try {
      id = await requestBackfill(db, { instrumentId, fromTs: new Date(fromUnix * 1000), toTs: new Date((toUnix - 60) * 1000), requestedBy }, backfillLimits);
    } catch (error) {
      if (error instanceof BackfillAdmissionError) {
        return reply.code(429).send({
          error: `resource_limit_exceeded:${error.resource}:${error.requested}:${error.limit}`,
          resource: error.resource,
          requested: error.requested,
          limit: error.limit,
        });
      }
      throw error;
    }
    const row = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", id).executeTakeFirstOrThrow();
    return reply.code(202).send({ job: jobDto(row, requestedBy) });
  });

  app.post<{ Body: { instrumentIds: number[]; fromUnix: number; toUnix: number } }>("/v1/backfill-jobs/batch", {
    onRequest: [requireApiKey],
    schema: {
      body: Type.Object({ instrumentIds: Type.Array(Id, { minItems: 1, maxItems: 1000, uniqueItems: true }), fromUnix: Unix, toUnix: Unix }, { additionalProperties: false }),
      response: {
        202: Type.Object({ jobs: Type.Array(Job), created: Type.Integer(), declined: Type.Integer(), limit: Type.Optional(ResourceLimitResponse) }),
        400: ErrorResponse,
        401: ErrorResponse,
        404: ErrorResponse,
      },
    },
  }, async (request, reply) => {
    const { instrumentIds, fromUnix, toUnix } = request.body;
    if (toUnix <= fromUnix || toUnix - fromUnix > 5 * 366 * 86400 || toUnix > Math.floor(Date.now() / 60000) * 60) {
      return reply.code(400).send({ error: "invalid_range: require closed minutes in [fromUnix,toUnix), maximum 1830 days" });
    }
    const found = await db.selectFrom("instruments").select("id").where("id", "in", instrumentIds).execute();
    if (found.length !== instrumentIds.length) return reply.code(404).send({ error: "instrument_not_found" });
    const requestedBy = caller(request);
    const jobs: ReturnType<typeof jobDto>[] = [];
    let admission: BackfillAdmissionError | null = null;
    for (const instrumentId of instrumentIds) {
      try {
        const id = await requestBackfill(db, { instrumentId, fromTs: new Date(fromUnix * 1000), toTs: new Date((toUnix - 60) * 1000), requestedBy }, backfillLimits);
        const row = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", id).executeTakeFirstOrThrow();
        jobs.push(jobDto(row, requestedBy));
      } catch (error) {
        if (error instanceof BackfillAdmissionError) {
          admission = error;
          break;
        }
        throw error;
      }
    }
    return reply.code(202).send({
      jobs,
      created: jobs.length,
      declined: instrumentIds.length - jobs.length,
      ...(admission ? { limit: { error: `resource_limit_exceeded:${admission.resource}:${admission.requested}:${admission.limit}`, resource: admission.resource, requested: admission.requested, limit: admission.limit } } : {}),
    });
  });

  app.get("/v1/backfill-plans", {
    onRequest: [requireApiKey],
    schema: { response: { 200: Type.Object({ plans: Type.Array(Plan) }), 401: ErrorResponse } },
  }, async () => {
    const plans = await listBackfillPlans(db);
    return { plans: plans.map(planDto) };
  });

  app.get<{ Params: { id: number } }>("/v1/backfill-plans/:id", {
    onRequest: [requireApiKey], schema: { params: Type.Object({ id: Id }), response: { 200: Type.Object({ plan: Plan }), 401: ErrorResponse, 404: ErrorResponse } },
  }, async (request, reply) => {
    const plan = await getBackfillPlan(db, request.params.id);
    return plan ? { plan: planDto(plan) } : reply.code(404).send({ error: "plan_not_found" });
  });
  app.get<{ Params: { id: number }; Querystring: { afterInstrumentId?: number; limit?: number } }>("/v1/backfill-plans/:id/items", {
    onRequest: [requireApiKey], schema: {
      params: Type.Object({ id: Id }), querystring: Type.Object({ afterInstrumentId: Type.Optional(Id), limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 200 })) }),
      response: { 200: Type.Object({ items: Type.Array(Type.Object({
        instrumentId: Id, dispatchStatus: Type.String(),
        rawStatus: Type.Union(RAW_PHASE_STATUSES.map((s) => Type.Literal(s))),
        htfStatus: Type.Union(HTF_PHASE_STATUSES.map((s) => Type.Literal(s))),
        rawJobId: Type.Union([Id, Type.Null()]), aggregationJobId: Type.Union([Type.String(), Type.Null()]),
        rawError: Type.Union([Type.String(), Type.Null()]), htfError: Type.Union([Type.String(), Type.Null()]),
        aggregationCursorUnix: Type.Union([Type.Integer(), Type.Null()]),
      }), { maxItems: 200 }), nextAfterInstrumentId: Type.Union([Id, Type.Null()]) }), 401: ErrorResponse, 404: ErrorResponse },
    },
  }, async (request, reply) => {
    if (!await db.selectFrom("backfill_plans").select("id").where("id", "=", request.params.id).executeTakeFirst())
      return reply.code(404).send({ error: "plan_not_found" });
    return listBackfillPlanItems(db, request.params.id, request.query.afterInstrumentId, request.query.limit);
  });

  app.post<{ Body: { instrumentIds: number[]; fromUnix: number; toUnix: number; idempotencyKey?: string } }>("/v1/backfill-plans", {
    onRequest: [requireApiKey],
    schema: {
      body: Type.Object({ instrumentIds: Type.Array(Id, { minItems: 1, maxItems: 1000, uniqueItems: true }), fromUnix: Unix, toUnix: Unix,
        idempotencyKey: Type.Optional(Type.String({ minLength: 1, maxLength: 128, pattern: "^[A-Za-z0-9._:-]+$" })),
      }, { additionalProperties: false }),
      response: { 202: Type.Object({ plan: Plan }), 400: ErrorResponse, 401: ErrorResponse, 404: ErrorResponse, 409: ErrorResponse },
      description: "Durable raw-to-all-11-HTF history plan. Supply a fresh idempotencyKey per intentional download and reuse it for transport retries, including after cancellation/completion. Without a key each POST is a new demand. status=completed means raw dispatch finished; pipeline reports execution across every item. Never enables collection.",
    },
  }, async (request, reply) => {
    const { instrumentIds, fromUnix, toUnix } = request.body;
    if (toUnix <= fromUnix || toUnix - fromUnix > 5 * 366 * 86400 || toUnix > Math.floor(Date.now() / 60000) * 60) {
      return reply.code(400).send({ error: "invalid_range: require closed minutes in [fromUnix,toUnix), maximum 1830 days" });
    }
    const found = await db.selectFrom("instruments").select("id").where("id", "in", instrumentIds).execute();
    if (found.length !== instrumentIds.length) return reply.code(404).send({ error: "instrument_not_found" });
    let id: number;
    try { id = await createBackfillPlan(
      db,
      { instrumentIds, fromTs: new Date(fromUnix * 1000), toTs: new Date((toUnix - 60) * 1000), requestedBy: caller(request),
        ...(request.body.idempotencyKey !== undefined ? { idempotencyKey: request.body.idempotencyKey } : {}) },
      backfillLimits, aggregationLimits,
    ); } catch (error) {
      if (error instanceof BackfillPlanConflict) return reply.code(409).send({ error: "idempotency_conflict" });
      throw error;
    }
    const plan = await getBackfillPlan(db, id);
    return reply.code(202).send({ plan: planDto(plan!) });
  });

  app.post<{ Params: { id: number } }>("/v1/backfill-plans/:id/retry-failed", {
    onRequest: [requireApiKey],
    schema: {
      params: Type.Object({ id: Id }), body: Type.Object({}, { additionalProperties: false }),
      response: { 202: Type.Object({ plan: Plan, created: Type.Boolean() }), 400: ErrorResponse, 401: ErrorResponse, 403: ErrorResponse, 404: ErrorResponse, 409: ErrorResponse },
      description: "Explicitly retry failed instruments of a terminal raw-to-HTF history workflow. The server preserves the parent range/errors and creates at most one linked child, even across different transport request IDs. Cancelled, legacy and outstanding workflows are not eligible. No automatic retry or live intent change.",
    },
  }, async (request, reply) => {
    try {
      const accepted = await retryFailedBackfillPlan(db, request.params.id, caller(request), backfillLimits, aggregationLimits);
      const plan = await getBackfillPlan(db, accepted.planId);
      return reply.code(202).send({ plan: planDto(plan!), created: accepted.created });
    } catch (error) {
      if (error instanceof BackfillPlanRetryError) return reply.code(error.statusCode).send({ error: error.code });
      throw error;
    }
  });

  app.post<{ Params: { id: number } }>("/v1/backfill-plans/:id/cancel", {
    onRequest: [requireApiKey],
    schema: { params: Type.Object({ id: Id }), response: { 200: Type.Object({ plan: Plan }), 401: ErrorResponse, 404: ErrorResponse } },
  }, async (request, reply) => {
    const cancelled = await cancelBackfillPlan(db, request.params.id);
    if (!cancelled) return reply.code(404).send({ error: "plan_not_found" });
    const plan = await getBackfillPlan(db, request.params.id);
    return { plan: planDto(plan!) };
  });

  const GapRepair = Type.Object({
    id: Id,
    instrumentId: Id,
    symbol: Type.String(),
    status: Type.Union([Type.Literal("queued"), Type.Literal("running"), Type.Literal("done"), Type.Literal("failed")]),
    gapsProcessed: Type.Integer(),
    filledMinutes: Type.Integer(),
    verifiedMinutes: Type.Integer(),
    error: Type.Union([Type.String(), Type.Null()]),
    createdAt: Type.String(),
    updatedAt: Type.String(),
  });

  app.get("/v1/gap-repairs", {
    onRequest: [requireApiKey],
    schema: {
      querystring: Type.Object({ limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 200, default: 100 })) }),
      response: { 200: Type.Object({ jobs: Type.Array(GapRepair) }), 401: ErrorResponse },
    },
  }, async (request) => {
    const query = request.query as { limit?: number };
    const jobs = await listGapRepairJobs(db, query.limit ?? 100);
    return {
      jobs: jobs.map((job) => ({
        ...job,
        createdAt: job.createdAt.toISOString(),
        updatedAt: job.updatedAt.toISOString(),
      })),
    };
  });

  app.post<{ Body: { instrumentIds: number[] } }>("/v1/gap-repairs", {
    onRequest: [requireApiKey],
    schema: {
      body: Type.Object({ instrumentIds: Type.Array(Id, { minItems: 1, maxItems: 1000, uniqueItems: true }) }, { additionalProperties: false }),
      response: { 202: Type.Object({ created: Type.Integer() }), 400: ErrorResponse, 401: ErrorResponse, 404: ErrorResponse },
    },
  }, async (request, reply) => {
    const found = await db.selectFrom("instruments").select("id").where("id", "in", request.body.instrumentIds).execute();
    if (found.length !== request.body.instrumentIds.length) return reply.code(404).send({ error: "instrument_not_found" });
    const ids = await createGapRepairJobs(db, request.body.instrumentIds);
    return reply.code(202).send({ created: ids.length });
  });

  app.post<{ Params: { id: number } }>("/v1/backfill-jobs/:id/cancel", {
    onRequest: [requireApiKey],
    schema: { params: Type.Object({ id: Id }), response: { 200: Type.Object({ job: Job }), 401: ErrorResponse, 404: ErrorResponse, 409: ErrorResponse } },
  }, async (request, reply) => {
    const row = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", request.params.id).executeTakeFirst();
    if (!row) return reply.code(404).send({ error: "job_not_found" });
    const requestedBy = caller(request);
    if (!row.requested_by.includes(requestedBy) && row.requested_by.some((interest) => interest.startsWith(`${requestedBy}:plan:`)))
      return reply.code(409).send({ error: "managed_by_history_plan" });
    if (row.requested_by.includes(requestedBy)) await cancelBackfillRequest(db, row.id, requestedBy);
    const current = await db.selectFrom("backfill_jobs").selectAll().where("id", "=", row.id).executeTakeFirstOrThrow();
    return { job: jobDto(current, requestedBy) };
  });

  app.get<{ Querystring: { limit?: number; afterInstrumentId?: number } }>("/v1/collection-targets", {
    onRequest: [requireApiKey],
    schema: {
      querystring: Type.Object({ limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 1000 })), afterInstrumentId: Type.Optional(Id) }),
      description: "Read saved collection choices without mutation. onlyMissingSupported=true advertises atomic insert-only admission on the bulk PUT; clients must require this capability before sending onlyMissing to a producer of unknown version.",
      response: { 200: Type.Object({ targets: Type.Array(Target), nextAfterInstrumentId: Type.Union([Id, Type.Null()]), onlyMissingSupported: Type.Literal(true) }), 401: ErrorResponse },
    },
  }, async (request) => {
    const limit = request.query.limit ?? 500;
    let query = db.selectFrom("collection_targets").selectAll().orderBy("instrument_id", "asc").limit(limit + 1);
    if (request.query.afterInstrumentId !== undefined) query = query.where("instrument_id", ">", request.query.afterInstrumentId);
    const rows = await query.execute();
    const page = rows.slice(0, limit);
    return {
      targets: page.map((row) => ({ instrumentId: row.instrument_id, enabled: row.enabled, lastCollectedUnix: row.last_collected_ts ? row.last_collected_ts.getTime() / 1000 : null, updatedAt: row.updated_at.toISOString() })),
      nextAfterInstrumentId: rows.length > limit ? page.at(-1)!.instrument_id : null,
      onlyMissingSupported: true,
    };
  });

  app.put<{ Params: { instrumentId: number }; Body: { enabled: boolean } }>("/v1/collection-targets/:instrumentId", {
    onRequest: [requireApiKey],
    schema: { params: Type.Object({ instrumentId: Id }), body: Type.Object({ enabled: Type.Boolean() }, { additionalProperties: false }), response: { 200: Type.Object({ instrumentId: Id, enabled: Type.Boolean() }), 401: ErrorResponse, 404: ErrorResponse } },
  }, async (request, reply) => {
    const { instrumentId } = request.params;
    const instrument = await db.selectFrom("instruments").select("id").where("id", "=", instrumentId).executeTakeFirst();
    if (!instrument) return reply.code(404).send({ error: "instrument_not_found" });
    await setCollectionTarget(db, instrumentId, request.body.enabled);
    return { instrumentId, enabled: request.body.enabled };
  });

  app.put<{ Body: { instrumentIds: number[]; enabled: boolean; onlyMissing?: boolean } }>("/v1/collection-targets", {
    onRequest: [requireApiKey],
    schema: {
      description: "Set explicit collection choices. onlyMissing=true inserts absent targets only and preserves existing enabled/disabled rows, including concurrent administrative changes. updated counts affected rows; enabled echoes the requested value, not every stored state. Read GET /v1/collection-targets for actual states.",
      body: Type.Object({ instrumentIds: Type.Array(Id, { minItems: 1, maxItems: 1000, uniqueItems: true }), enabled: Type.Boolean(), onlyMissing: Type.Optional(Type.Boolean()) }, { additionalProperties: false }),
      response: { 200: Type.Object({ updated: Type.Integer(), enabled: Type.Boolean() }), 400: ErrorResponse, 401: ErrorResponse, 404: ErrorResponse },
    },
  }, async (request, reply) => {
    const { instrumentIds, enabled, onlyMissing = false } = request.body;
    const found = await db.selectFrom("instruments").select("id").where("id", "in", instrumentIds).execute();
    if (found.length !== instrumentIds.length) return reply.code(404).send({ error: "instrument_not_found" });
    const updated = await setCollectionTargets(db, instrumentIds, enabled, onlyMissing);
    return { updated, enabled };
  });
}
