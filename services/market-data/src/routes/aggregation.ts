import { Type, type Static } from "@sinclair/typebox";
import type { FastifyInstance } from "fastify";
import type { Kysely } from "kysely";
import type { MarketDataDB } from "../db/schema.js";
import { TIMEFRAMES, bucketBounds } from "../aggregation/model.js";
import {
  AggregationError, cancelAggregationJob, createAggregationJob, getAggregationJob,
  getAggregationStatus, getLiveOverview, listAggregationJobs, listAggregationTargets, readAggregateCandles,
  type AggregationLimits,
} from "../aggregation/storage.js";
import type { ApiKeyGuard } from "./v1.js";

const Id = Type.Integer({ minimum: 1, maximum: 2_147_483_647 });
const Unix = Type.Integer({ minimum: 0, maximum: 4_102_444_800, multipleOf: 60 });
const NullableUnix = Type.Union([Type.Integer(), Type.Null()]);
const Timeframe = Type.Union(TIMEFRAMES.map((value) => Type.Literal(value)));
const Timeframes = Type.Array(Timeframe, { minItems: 1, maxItems: 11, uniqueItems: true });
const ErrorDto = Type.Object({ error: Type.String(), message: Type.Optional(Type.String()) });
const Snapshot = Type.Object({ epoch: Type.String({ minLength: 1, maxLength: 128 }), revision: Type.String({ pattern: "^[0-9]+$", maxLength: 128 }) });
const Decimal = Type.String({ maxLength: 260, pattern: "^[0-9]+(?:\\.[0-9]+)?$" });
const Candle = Type.Object({ open: Decimal, high: Decimal, low: Decimal, close: Decimal, volume: Decimal, quoteTurnover: Decimal });
const Aggregate = Type.Object({
  instrumentId: Id, timeframe: Timeframe, openTimeUnix: Type.Integer(), endTimeUnix: Type.Integer(),
  candle: Type.Union([Candle, Type.Null()]), timeClosed: Type.Boolean(), realComplete: Type.Boolean(),
  realMinutes: Type.Integer(), expectedMinutes: Type.Integer(), dataThroughUnix: NullableUnix, maxMinuteUnix: NullableUnix,
  highTimeUnix: NullableUnix, lowTimeUnix: NullableUnix,
  quality: Type.Record(Type.String(), Type.Unknown()), provenance: Type.Record(Type.String(), Type.Unknown()),
  computedAt: Type.String(), materializationAgeSeconds: Type.Number(), sourceLagSeconds: Type.Union([Type.Number(), Type.Null()]),
  revision: Type.String(), current: Type.Boolean(), liveEnabled: Type.Boolean(), stale: Type.Boolean(),
});
const Page = Type.Object({ candles: Type.Array(Aggregate, { maxItems: 1000 }), heads: Type.Array(Aggregate, { maxItems: 1 }),
  snapshot: Snapshot, nextCursorUnix: NullableUnix, checkedAt: Type.String() });
const Target = Type.Object({ instrumentId: Id, timeframe: Timeframe, enabled: Type.Boolean(), revision: Type.String(), updatedAt: Type.String() });
const Job = Type.Object({
  id: Type.String({ format: "uuid" }), instrumentId: Id, kind: Type.String(), timeframes: Timeframes,
  fromUnix: Type.Integer(), toUnix: Type.Integer(), effectiveFromUnix: Type.Integer(), effectiveToUnix: Type.Integer(), cursorUnix: Type.Integer(),
  status: Type.String(), error: Type.Union([Type.String(), Type.Null()]), sourceEpoch: Type.String(), sourceGeneration: Type.Union([Type.String(), Type.Null()]),
  createdAt: Type.String(), updatedAt: Type.String(),
});
const ReadQuery = Type.Object({
  instrumentId: Id, timeframe: Timeframe, fromUnix: Unix, toUnix: Unix,
  includePartial: Type.Optional(Type.Boolean()), includeCurrent: Type.Optional(Type.Boolean()),
  limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 1000 })), afterUnix: Type.Optional(Unix), cutoffUnix: Type.Optional(Unix),
  snapshotEpoch: Type.Optional(Type.String({ minLength: 1, maxLength: 128 })),
  snapshotRevision: Type.Optional(Type.String({ pattern: "^[0-9]+$", minLength: 1, maxLength: 128 })),
}, { additionalProperties: false });
const SelectionQuery = Type.Object({ instrumentId: Id }, { additionalProperties: false });
const JobBody = Type.Object({ instrumentId: Id, fromUnix: Unix, toUnix: Unix, timeframes: Type.Optional(Timeframes),
  idempotencyKey: Type.String({ minLength: 1, maxLength: 128, pattern: "^[A-Za-z0-9._:-]+$" }) }, { additionalProperties: false });
const JobParams = Type.Object({ id: Type.String({ format: "uuid" }) }, { additionalProperties: false });
const errors = { 400: ErrorDto, 401: ErrorDto, 404: ErrorDto, 409: ErrorDto, 429: ErrorDto };
const MAX_RANGE_SECONDS = 5 * 366 * 86400;

export interface AggregationRouteOptions {
  db: Kysely<MarketDataDB>;
  requireApiKey: ApiKeyGuard;
  aggregationLimits?: AggregationLimits;
  catchupCapacity?: import("../aggregation/runtime.js").CatchupCapacity;
}

/** HTTP is a bounded, saved-only facade. All execution/ownership belongs to storage/runtime. */
export function registerAggregationRoutes(app: FastifyInstance, { db, requireApiKey, aggregationLimits, catchupCapacity }: AggregationRouteOptions): void {
  // Keep producer errors typed and actionable without converting an unavailable
  // source into an empty successful page. The hook is scoped to these routes.
  app.register((routes, _options, done) => {
    routes.setErrorHandler((error, request, reply) => {
      if (error instanceof AggregationError) return reply.code(error.statusCode).send({ error: error.code, message: error.message });
      if (error instanceof Error && "validation" in error) return reply.code(400).send({ error: "invalid_aggregation_request", message: error.message });
      if (error instanceof Error && "statusCode" in error && (error.statusCode === 400 || error.statusCode === 413))
        return reply.code(error.statusCode).send({ error: "invalid_aggregation_request" });
      request.log.error(error, "aggregate API failed");
      return reply.code(500).send({ error: "aggregation_request_failed" });
    });

    const requireInstrument = async (instrumentId: number) => {
      if (!await db.selectFrom("instruments").select("id").where("id", "=", instrumentId).executeTakeFirst())
        throw new AggregationError("instrument_not_found", "Instrument not found", 404);
    };
    const read = async (query: Static<typeof ReadQuery>, includeEmptyCoverage: boolean) => {
      const { snapshotEpoch, snapshotRevision, ...input } = query;
      if (input.toUnix <= input.fromUnix || input.toUnix - input.fromUnix > MAX_RANGE_SECONDS)
        throw new AggregationError("invalid_range", "Expected [fromUnix,toUnix), maximum 1830 days");
      if ((snapshotEpoch === undefined) !== (snapshotRevision === undefined))
        throw new AggregationError("invalid_snapshot", "Provide both snapshotEpoch and snapshotRevision");
      if (input.afterUnix !== undefined && (input.afterUnix < input.fromUnix || input.afterUnix >= input.toUnix || snapshotEpoch === undefined))
        throw new AggregationError("invalid_cursor", "Cursor must belong to the requested range and include its snapshot");
      await requireInstrument(input.instrumentId);
      return readAggregateCandles(db, { ...input, includeEmptyCoverage, limit: input.limit ?? 200, includePartial: input.includePartial ?? false,
        includeCurrent: input.includeCurrent ?? false,
        ...(snapshotEpoch !== undefined && snapshotRevision !== undefined ? { snapshot: { epoch: snapshotEpoch, revision: snapshotRevision } } : {}),
      });
    };
    for (const path of ["candles", "coverage"] as const) routes.get<{ Querystring: Static<typeof ReadQuery> }>(`/v1/aggregates/${path}`, {
      onRequest: [requireApiKey], schema: { querystring: ReadQuery, response: { 200: Page, ...errors },
        description: path === "candles"
          ? "Saved UTC aggregates only; default closed and real-complete. Partial/current require explicit flags. Decimal OHLCV strings. Pagination must retain range and returned snapshot; changes return 409. No calculation or exchange fetch."
          : "Bounded saved aggregate quality/provenance; includePartial=true explicitly includes incomplete/empty saved buckets (candle=null), includeCurrent=true heads. Missing materializations are unknown, not complete empty candles. No raw scan or exchange fetch.",
      },
    }, (request) => read(request.query, path === "coverage"));

    routes.get<{ Querystring: { instrumentId: number; timeframe: Static<typeof Timeframe> } }>("/v1/aggregates/heads", {
      onRequest: [requireApiKey], schema: { querystring: Type.Object({ instrumentId: Id, timeframe: Timeframe }, { additionalProperties: false }), response: { 200: Page, ...errors },
        description: "Explicit current saved head. It may be partial, absent or stale. Does not reconstruct a historical intrabucket cutoff.",
      },
    }, async (request) => {
      await requireInstrument(request.query.instrumentId);
      // Disabled live may retain a head from an older UTC period. Do not hide
      // that persisted/stale head by constraining the lookup to today's bucket.
      const saved = await db.selectFrom("aggregation_heads").select(["open_time_unix", "end_time_unix"])
        .where("instrument_id", "=", request.query.instrumentId).where("timeframe", "=", request.query.timeframe).executeTakeFirst();
      const bounds = saved ? { openTimeUnix: Number(saved.open_time_unix), endTimeUnix: Number(saved.end_time_unix) }
        : bucketBounds(request.query.timeframe, Math.floor(Date.now() / 1000));
      return readAggregateCandles(db, { ...request.query, fromUnix: Math.max(0, bounds.openTimeUnix), toUnix: bounds.endTimeUnix, includeCurrent: true, limit: 1 });
    });

    routes.get<{ Querystring: { instrumentId: number } }>("/v1/aggregates/targets", {
      onRequest: [requireApiKey], schema: { querystring: SelectionQuery, response: { 200: Type.Object({ targets: Type.Array(Target, { maxItems: 11 }) }), ...errors } },
    }, async (request) => { await requireInstrument(request.query.instrumentId); return { targets: await listAggregationTargets(db, request.query.instrumentId) }; });
    routes.put<{ Params: { instrumentId: number }; Body: { enabled: boolean; timeframes?: Static<typeof Timeframes> } }>("/v1/aggregates/targets/:instrumentId", {
      onRequest: [requireApiKey], schema: { params: Type.Object({ instrumentId: Id }, { additionalProperties: false }),
        body: Type.Object({ enabled: Type.Boolean(), timeframes: Type.Optional(Timeframes) }, { additionalProperties: false }),
        response: { 200: Type.Object({ targets: Type.Array(Target, { maxItems: 11 }) }), ...errors },
        description: "Managed-mode legacy endpoint: independent HTF live choices are rejected. Use ordinary raw collection controls; all 11 HTFs follow them.",
      },
    }, () => { throw new AggregationError("managed_live_targets", "All HTF live periods follow ordinary raw collection targets; independent HTF changes are not supported", 409); });

    routes.get<{ Querystring: { afterInstrumentId?: number; limit?: number; instrumentId?: number } }>("/v1/aggregates/live", {
      onRequest: [requireApiKey], schema: { querystring: Type.Object({ afterInstrumentId: Type.Optional(Id), instrumentId: Type.Optional(Id),
        limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 100 })) }, { additionalProperties: false }),
        description: "Bounded saved-state live readiness for all 11 periods. Raw intent, raw waiting, actual checkpoints, materialized heads and throttling are separate. Never launches work or scans raw history.",
      },
    }, async (request) => ({ ...await getLiveOverview(db, request.query), catchupCapacity: catchupCapacity?.snapshot() }));

    routes.post<{ Body: Static<typeof JobBody> }>("/v1/aggregates/jobs", {
      onRequest: [requireApiKey], schema: { body: JobBody, response: { 202: Type.Object({ job: Job }), ...errors },
        description: "Explicit asynchronous historical fill from saved closed 1m only. Default all 11 periods; retains original and effective whole-bucket bounds. Required idempotencyKey reconnects retry after lost ACK. Does not enable live/raw collection.",
      },
    }, async (request, reply) => {
      const input = request.body;
      if (input.toUnix <= input.fromUnix || input.toUnix - input.fromUnix > MAX_RANGE_SECONDS || input.toUnix > Math.floor(Date.now() / 60000) * 60)
        throw new AggregationError("invalid_range", "Expected closed minutes in [fromUnix,toUnix), maximum 1830 days");
      const job = await createAggregationJob(db, { ...input, timeframes: input.timeframes ?? [...TIMEFRAMES] }, aggregationLimits);
      return reply.code(202).send({ job });
    });
    routes.get<{ Querystring: { instrumentId?: number; limit?: number } }>("/v1/aggregates/jobs", {
      onRequest: [requireApiKey], schema: { querystring: Type.Object({ instrumentId: Type.Optional(Id), limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 100 })) }, { additionalProperties: false }),
        response: { 200: Type.Object({ jobs: Type.Array(Job, { maxItems: 100 }) }), ...errors }, description: "Most recent saved jobs, at most 100; status reads never start work.",
      },
    }, async (request) => ({ jobs: await listAggregationJobs(db, { ...request.query, limit: request.query.limit ?? 50 }) }));
    routes.get<{ Params: { id: string } }>("/v1/aggregates/jobs/:id", {
      onRequest: [requireApiKey], schema: { params: JobParams, response: { 200: Type.Object({ job: Job }), ...errors } },
    }, async (request) => ({ job: await getAggregationJob(db, request.params.id) }));
    routes.post<{ Params: { id: string } }>("/v1/aggregates/jobs/:id/cancel", {
      onRequest: [requireApiKey], schema: { params: JobParams, response: { 200: Type.Object({ job: Job }), ...errors }, description: "Cancel owned historical work without deleting raw or saved aggregates. Live work is controlled through targets." },
    }, async (request) => ({ job: await cancelAggregationJob(db, request.params.id) }));
    routes.get<{ Querystring: { instrumentId: number } }>("/v1/aggregates/status", {
      onRequest: [requireApiKey], schema: { querystring: SelectionQuery, response: { 200: Type.Object({ pendingJobs: Type.Integer(), dirtyInstruments: Type.Integer(), dirtyBytes: Type.Integer(), oldestDirtyAt: Type.Union([Type.String(), Type.Null()]), targets: Type.Array(Target, { maxItems: 11 }) }), ...errors } },
    }, async (request) => { await requireInstrument(request.query.instrumentId); return getAggregationStatus(db, request.query.instrumentId); });
    done();
  });
}
