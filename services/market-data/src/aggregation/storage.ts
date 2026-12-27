import { createHash, randomUUID } from "node:crypto";
import { sql, type Kysely, type Selectable } from "kysely";
import type { AggregatedCandlesTable, MarketDataDB } from "../db/schema.js";
import { TIMEFRAMES, bucketBounds, project, type Accumulator, type Timeframe } from "./model.js";

export interface AggregationLimits {
  pageSize: number; maxPendingJobs: number; maxWorkMinutes: number;
  maxDatabaseBytes: number; rawReserveBytes: number; estimatedBytesPerMinute: number;
  statementTimeoutMs: number; leaseMs: number; tickMs: number; maxTargets: number;
  liveWorkers: number; catchupWorkers: number; liveReserveJobs: number;
}
export const DEFAULT_AGGREGATION_LIMITS: AggregationLimits = {
  pageSize: 1000, maxPendingJobs: 100, maxWorkMinutes: 5_270_400,
  maxDatabaseBytes: 100 * 1024 ** 3, rawReserveBytes: 5 * 1024 ** 3,
  estimatedBytesPerMinute: 512, statementTimeoutMs: 5000, leaseMs: 30_000, tickMs: 1000, maxTargets: 4096,
  liveWorkers: 1, catchupWorkers: 0, liveReserveJobs: 0,
};
export class AggregationError extends Error {
  constructor(public readonly code: string, message: string, public readonly statusCode = 400) { super(message); }
}
export interface HistoryAggregationInput {
  instrumentId: number; timeframes: Timeframe[]; fromUnix: number; toUnix: number; idempotencyKey: string;
}
export interface AggregationTargetInput { instrumentId: number; timeframe: Timeframe; enabled: boolean }
export interface LiveProgress {
  version: 1;
  floors: Partial<Record<Timeframe, number>>;
  phase: "bootstrap" | "catchup" | "fresh";
  goalUnix: number;
  admitted: boolean;
  started: boolean;
}
/** Optional additive metadata; shipped v1 checkpoints without it remain readable. */
export function liveProgress(checkpoint: unknown): LiveProgress | undefined {
  if (!checkpoint || typeof checkpoint !== "object" || !("live" in checkpoint)) return undefined;
  const value = checkpoint.live;
  if (!value || typeof value !== "object" || !("version" in value) || value.version !== 1 || !("floors" in value)
    || !value.floors || typeof value.floors !== "object" || !("phase" in value) || !["bootstrap", "catchup", "fresh"].includes(String(value.phase))
    || !("goalUnix" in value) || !Number.isSafeInteger(value.goalUnix) || Number(value.goalUnix) < 0 || Number(value.goalUnix) % 60 !== 0
    || !("admitted" in value) || typeof value.admitted !== "boolean" || !("started" in value) || typeof value.started !== "boolean"
    || Object.entries(value.floors).length > TIMEFRAMES.length || Object.entries(value.floors).some(([tf, floor]) =>
      !(TIMEFRAMES as readonly string[]).includes(tf) || !Number.isSafeInteger(floor) || Number(floor) < 0 || Number(floor) % 60 !== 0))
    throw new AggregationError("incompatible_live_checkpoint", "Incompatible saved live progress", 409);
  return value as LiveProgress;
}

export const WINDOW_WARMUP = "live-warmup:window:";

/** Caller holds the settings lock; mirror only actual raw outcomes, never user intent that lost an onlyMissing race. */
export async function lockLiveTargetOwners(db: Kysely<MarketDataDB>, instrumentIds: number[]): Promise<void> {
  if (!instrumentIds.length) return;
  const jobs = await db.selectFrom("aggregation_jobs").select("id").where((eb) => eb.or([
    eb("kind", "=", "live"), eb.and([eb("kind", "=", "history"), eb("idempotency_key", "like", `${WINDOW_WARMUP}%`)]),
  ])).where("instrument_id", "in", instrumentIds)
    .where("status", "in", ["queued", "running"]).orderBy("instrument_id").orderBy("id").forUpdate().execute();
  if (jobs.length) await db.selectFrom("aggregation_fences").select("job_id").where("job_id", "in", jobs.map((job) => job.id))
    .orderBy("instrument_id").orderBy("job_id").forUpdate().execute();
}

export async function mirrorCollectionTargets(db: Kysely<MarketDataDB>, rows: { instrument_id: number; enabled: boolean }[]): Promise<void> {
  if (!rows.length) return;
  const changed = await db.insertInto("aggregation_targets").values(rows.flatMap((row) => TIMEFRAMES.map((timeframe) => ({
    instrument_id: row.instrument_id, timeframe, enabled: row.enabled,
  })))).onConflict((oc) => oc.columns(["instrument_id", "timeframe"]).doUpdateSet({ enabled: sql`excluded.enabled`,
    revision: sql`nextval('aggregation_generation_seq')`, updated_at: new Date() })
    .where(sql<boolean>`aggregation_targets.enabled IS DISTINCT FROM excluded.enabled`)).returning("instrument_id").execute();
  const ids = [...new Set(changed.map((row) => row.instrument_id))];
  const disabled = rows.filter((row) => !row.enabled).map((row) => row.instrument_id);
  if (!ids.length && !disabled.length) return;
  const jobs = await db.updateTable("aggregation_jobs").set({ status: "cancelled", lease_token: null, lease_until: null, updated_at: new Date() })
    .where((eb) => eb.or([
      ...(ids.length ? [eb.and([eb("kind", "=", "live"), eb("instrument_id", "in", ids)])] : []),
      ...(disabled.length ? [eb.and([eb("kind", "=", "history"), eb("idempotency_key", "like", `${WINDOW_WARMUP}%`),
        eb("instrument_id", "in", disabled)])] : []),
    ])).where("status", "in", ["queued", "running"]).returning("id").execute();
  if (jobs.length) {
    const jobIds = jobs.map((job) => job.id);
    // Match the shipped canonical batch trigger's fence order, after job ownership.
    await db.selectFrom("aggregation_fences").select("job_id").where("job_id", "in", jobIds)
      .orderBy("instrument_id").orderBy("job_id").forUpdate().execute();
    await db.deleteFrom("aggregation_fences").where("job_id", "in", jobIds).execute();
  }
}

/** Bounded startup repair of the projection, including obsolete independent HTF intent. No raw demand is created. */
export async function reconcileCollectionTargets(db: Kysely<MarketDataDB>, limit = 128): Promise<void> {
  const frames = JSON.stringify(TIMEFRAMES);
  const candidates = await sql<{ instrument_id: number }>`SELECT instrument_id FROM (
    SELECT c.instrument_id FROM collection_targets c WHERE EXISTS (
      SELECT 1 FROM jsonb_array_elements_text(${frames}::jsonb) f(timeframe)
      LEFT JOIN aggregation_targets a ON a.instrument_id=c.instrument_id AND a.timeframe=f.timeframe
      WHERE a.instrument_id IS NULL OR a.enabled IS DISTINCT FROM c.enabled)
    UNION SELECT a.instrument_id FROM aggregation_targets a WHERE a.enabled
      AND NOT EXISTS(SELECT 1 FROM collection_targets c WHERE c.instrument_id=a.instrument_id AND c.enabled)
    ) candidates ORDER BY instrument_id LIMIT ${Math.max(1, Math.min(limit, 128))}`.execute(db);
  if (!candidates.rows.length) return;
  await db.transaction().execute(async (tx) => {
    await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
    const ids = candidates.rows.map((row) => row.instrument_id);
    const selected = await tx.selectFrom("collection_targets").select(["instrument_id", "enabled"]).where("instrument_id", "in", ids).execute();
    const byId = new Map(selected.map((row) => [row.instrument_id, row.enabled]));
    await mirrorCollectionTargets(tx, ids.map((instrument_id) => ({ instrument_id, enabled: byId.get(instrument_id) ?? false })));
  });
}

/** Trusted, explicit single-attempt authorization; never invoked by startup or public target writes. */
export async function recoverFailedLiveJob(db: Kysely<MarketDataDB>, input: {
  instrumentId: number; expectedFailedJobId: string; expectedIntentGeneration: string;
}) {
  if (db.isTransaction) throw new AggregationError("recovery_requires_own_transaction",
    "Use a standalone service database connection; recovery must own its atomic transaction", 409);
  if (!Number.isSafeInteger(input.instrumentId) || input.instrumentId <= 0
    || typeof input.expectedFailedJobId !== "string" || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(input.expectedFailedJobId)
    || typeof input.expectedIntentGeneration !== "string" || !/^[1-9][0-9]{0,18}$/.test(input.expectedIntentGeneration)
    || BigInt(input.expectedIntentGeneration) > 9223372036854775807n)
    throw new AggregationError("invalid_recovery_request", "Expected an instrument, failed UUID and canonical positive bigint generation");
  const recover = async (tx: Kysely<MarketDataDB>) => {
    // Keep a stricter caller budget; an unbounded operator connection never
    // turns the existing five-second statement/lock-wait budget into infinity.
    await sql`SELECT set_config('statement_timeout',least(nullif(extract(epoch FROM current_setting('statement_timeout')::interval)*1000,0),
      ${DEFAULT_AGGREGATION_LIMITS.statementTimeoutMs})::bigint::text,true)`.execute(tx);
    await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
    const targets = await tx.selectFrom("aggregation_targets").select(["timeframe", "enabled", "revision"])
      .where("instrument_id", "=", input.instrumentId).execute();
    const generation = targets.filter((target) => target.enabled).reduce((largest, target) =>
      BigInt(target.revision) > BigInt(largest) ? target.revision : largest, "0");
    if (generation !== input.expectedIntentGeneration)
      throw new AggregationError("recovery_stale", "Managed live intent generation has changed; no recovery was granted", 409);
    // Only lock the exact TERMINAL predecessor. Never lock a healthy owner or
    // a raw row before source fences; control/new-owner creation share 716243921.
    const failed = await tx.selectFrom("aggregation_jobs").selectAll().where("id", "=", input.expectedFailedJobId)
      .where("instrument_id", "=", input.instrumentId).where("kind", "=", "live").where("status", "=", "failed")
      .where("request_hash", "=", `live-intent:${generation}`).forUpdate().executeTakeFirst();
    if (!failed) throw new AggregationError("recovery_stale", "Expected failed live owner does not match the current intent", 409);
    if (!await tx.selectFrom("collection_targets").select("instrument_id").where("instrument_id", "=", input.instrumentId)
      .where("enabled", "=", true).executeTakeFirst())
      throw new AggregationError("recovery_raw_disabled", "Recovery requires an existing enabled raw collection target", 409);
    if (targets.length !== TIMEFRAMES.length || !TIMEFRAMES.every((tf) => targets.some((target) => target.timeframe === tf && target.enabled)))
      throw new AggregationError("recovery_projection_mismatch", "Recovery requires all eleven targets to agree with raw intent", 409);
    if (await tx.selectFrom("aggregation_jobs").select("id").where("instrument_id", "=", input.instrumentId).where("kind", "=", "live")
      .where("status", "in", ["queued", "running"]).executeTakeFirst())
      throw new AggregationError("recovery_active_owner", "An active live owner must not be interrupted", 409);
    if (failed.lease_token !== null || failed.lease_until !== null || await tx.selectFrom("aggregation_fences").select("job_id")
      .where("job_id", "=", failed.id).executeTakeFirst())
      throw new AggregationError("recovery_terminal_ownership", "Failed owner retains a lease or fence; reconcile ownership before recovery", 409);
    const predecessors = await tx.selectFrom("aggregation_jobs").select(["id", sql<string>`updated_at::text`.as("stamp")])
      .where("instrument_id", "=", input.instrumentId).where("kind", "=", "live").where("status", "in", ["cancelled", "failed"])
      .orderBy("updated_at", "desc").limit(2).execute();
    if (predecessors[0]?.id !== failed.id || predecessors[1]?.stamp === predecessors[0]?.stamp)
      throw new AggregationError("recovery_predecessor_changed", "Expected failed checkpoint is not the unambiguous worker predecessor", 409);
    const source = await tx.selectFrom("candle_source_identity").select("epoch").where("id", "=", 1).executeTakeFirst();
    if (source?.epoch !== failed.source_epoch)
      throw new AggregationError("incompatible_source_epoch", "Failed checkpoint belongs to another source epoch", 409);
    try {
      const cp = failed.checkpoint;
      if (!cp || typeof cp !== "object" || !("version" in cp) || cp.version !== 1 || !("accumulators" in cp)
        || !cp.accumulators || typeof cp.accumulators !== "object" || Array.isArray(cp.accumulators)
        || Object.keys(cp.accumulators).length > TIMEFRAMES.length) throw new Error("Incompatible aggregation checkpoint");
      validateTimeframes(failed.timeframes);
      if (!liveProgress(cp)) throw new Error("Missing managed live progress");
      for (const [tf, value] of Object.entries(cp.accumulators)) {
        if (!failed.timeframes.some((timeframe) => timeframe === tf)) throw new Error("Unexpected saved accumulator timeframe");
        const acc = value as Accumulator;
        project(acc, Math.max(acc.endTimeUnix, acc.lastMinuteOpenTimeUnix === null ? 0 : acc.lastMinuteOpenTimeUnix + 60));
      }
    } catch (cause) {
      const error = new AggregationError("incompatible_live_checkpoint", "Failed live checkpoint is incompatible; no recovery was granted", 409);
      error.cause = cause; throw error;
    }
    const next = (await sql<{ generation: string }>`SELECT nextval('aggregation_generation_seq')::text generation`.execute(tx)).rows[0]!.generation;
    if (BigInt(next) <= BigInt(generation)) throw new AggregationError("recovery_stale", "Generation sequence does not advance current intent", 409);
    // Single statement-lived authorization, no retained RAM state. The ordinary
    // worker owns replacement identity, safe bucket rebuild and all admission.
    const authorized = await tx.updateTable("aggregation_targets").set({ revision: next, updated_at: new Date() })
      .where("instrument_id", "=", input.instrumentId).returning(["timeframe", "enabled", "revision"]).execute();
    if (authorized.length !== TIMEFRAMES.length || !TIMEFRAMES.every((tf) => authorized.some((target) =>
      target.timeframe === tf && target.enabled && target.revision === next)))
      throw new AggregationError("recovery_projection_changed", "Recovery did not authorize exactly eleven unchanged enabled targets", 409);
    return { outcome: "authorized" as const, instrumentId: input.instrumentId, failedJobId: failed.id, oldGeneration: generation, newGeneration: next };
  };
  return db.transaction().execute(recover);
}

export type LiveReadiness = "disabled" | "pending" | "warming" | "catching_up" | "waiting_raw" | "throttled" | "fresh" | "failed";
export interface LiveOverviewInput { afterInstrumentId?: number; limit?: number; instrumentId?: number }
export function getLiveOverview(db: Kysely<MarketDataDB>, input: LiveOverviewInput = {}, now = Math.floor(Date.now() / 1000)) {
  return db.isTransaction ? readLiveOverview(db, input, now)
    : db.transaction().setIsolationLevel("repeatable read").execute((tx) => readLiveOverview(tx, input, now));
}
async function readLiveOverview(db: Kysely<MarketDataDB>, input: LiveOverviewInput, now: number) {
  const limit = Math.max(1, Math.min(input.limit ?? 50, 100));
  let selection = db.selectFrom("instruments as i").leftJoin("collection_targets as c", "c.instrument_id", "i.id")
    .leftJoin("instrument_watermarks as w", "w.instrument_id", "i.id").select(["i.id", "i.symbol", "c.enabled", "w.latest_open_time", "w.latest_received_at"])
    .where("i.id", ">", input.afterInstrumentId ?? 0).orderBy("i.id").limit(limit + 1);
  if (input.instrumentId !== undefined) selection = selection.where("i.id", "=", input.instrumentId);
  else selection = selection.where((eb) => eb.or([eb("c.instrument_id", "is not", null), eb.exists(
    eb.selectFrom("aggregation_targets as a").select("a.instrument_id").whereRef("a.instrument_id", "=", "i.id"))]));
  const all = await selection.execute(), page = all.slice(0, limit), ids = page.map((row) => row.id);
  const heads = ids.length ? await db.selectFrom("aggregation_heads").select(["instrument_id", "timeframe", "open_time_unix", "end_time_unix",
    "real_minutes", "expected_minutes", "data_through_unix", "max_minute_unix", "provenance", "computed_at"]).where("instrument_id", "in", ids).execute() : [];
  const targets = ids.length ? await db.selectFrom("aggregation_targets").select(["instrument_id", "timeframe", "enabled"]).where("instrument_id", "in", ids).execute() : [];
  const invalidated = ids.length ? await sql<{ instrument_id: number; timeframe: string }>`SELECT h.instrument_id,h.timeframe FROM aggregation_heads h
    WHERE h.instrument_id=ANY(${ids}::integer[]) AND (
      h.provenance->>'sourceEpoch' IS DISTINCT FROM (SELECT epoch::text FROM candle_source_identity WHERE id=1)
      OR EXISTS(SELECT 1 FROM aggregation_dirty d WHERE d.instrument_id=h.instrument_id AND d.generation>=h.revision
        AND d.spans && int8multirange(int8range(h.open_time_unix,greatest(h.open_time_unix,least(h.end_time_unix,${Math.floor(now / 60) * 60}::bigint)),'[)'))))`.execute(db) : { rows: [] };
  const jobs = ids.length ? await sql<Selectable<MarketDataDB["aggregation_jobs"]>>`SELECT j.* FROM unnest(${ids}::integer[]) selected(instrument_id)
    CROSS JOIN LATERAL (SELECT * FROM aggregation_jobs WHERE instrument_id=selected.instrument_id AND kind='live'
      ORDER BY CASE WHEN status IN ('queued','running') THEN 0 ELSE 1 END,updated_at DESC,id DESC LIMIT 1) j`.execute(db) : { rows: [] };
  const expectedRaw = Math.floor(now / 60) * 60 - 60;
  const items = page.map((row) => {
    const job = jobs.rows.find((candidate) => candidate.instrument_id === row.id), progress = liveProgress(job?.checkpoint);
    const rawLatest = row.latest_open_time ? row.latest_open_time.getTime() / 1000 : null;
    const registered = row.latest_received_at?.getTime();
    const rawClose = rawLatest === null ? null : (rawLatest + 60) * 1000;
    const rawRegistrationLagMs = registered !== undefined && rawClose !== null && registered >= rawClose ? registered - rawClose : null;
    const cursor = job ? Number(job.cursor_unix) : null, rawEnabled = row.enabled ?? false;
    const timeframes = TIMEFRAMES.map((timeframe) => {
      const head = heads.find((candidate) => candidate.instrument_id === row.id && candidate.timeframe === timeframe);
      const enabled = targets.some((target) => target.instrument_id === row.id && target.timeframe === timeframe && target.enabled);
      let sourceThrough: number | null = null;
      if (head?.provenance && typeof head.provenance === "object" && "sourceThroughUnix" in head.provenance
        && typeof head.provenance.sourceThroughUnix === "number") sourceThrough = head.provenance.sourceThroughUnix;
      let state: LiveReadiness = "pending";
      if (!rawEnabled) state = "disabled";
      else if (job?.status === "failed") state = "failed";
      else if (job?.error?.startsWith("waiting_" ) && job.error !== "waiting_raw") state = "throttled";
      else if (job?.error === "waiting_raw") state = "waiting_raw";
      else if (progress?.phase === "bootstrap") state = "warming";
      else if (progress?.phase === "catchup") state = "catching_up";
      else if (rawLatest === null || rawLatest < expectedRaw) state = "waiting_raw";
      else if (enabled && (job?.status === "queued" || job?.status === "running") && progress?.phase === "fresh" && cursor !== null && cursor >= expectedRaw + 60 && head
        && !invalidated.rows.some((candidate) => candidate.instrument_id === row.id && candidate.timeframe === timeframe)
        && Number(head.open_time_unix) === bucketBounds(timeframe, now).openTimeUnix && sourceThrough !== null && sourceThrough >= expectedRaw + 60) state = "fresh";
      else if (job) state = "catching_up";
      return { timeframe, enabled, state, floorUnix: progress?.floors[timeframe] ?? null,
        head: head ? { openTimeUnix: Number(head.open_time_unix), endTimeUnix: Number(head.end_time_unix), realMinutes: head.real_minutes,
          registrationToHeadMs: state === "fresh" && registered !== undefined && rawRegistrationLagMs !== null
            && head.max_minute_unix !== null && Number(head.max_minute_unix) === rawLatest && head.computed_at.getTime() >= registered
            ? head.computed_at.getTime() - registered : null,
          expectedMinutes: head.expected_minutes, dataThroughUnix: head.data_through_unix === null ? null : Number(head.data_through_unix),
          maxMinuteUnix: head.max_minute_unix === null ? null : Number(head.max_minute_unix), sourceThroughUnix: sourceThrough,
          // Freshness of materialization is independent of real-minute completeness.
          // A retained head while enabled/warming must not look fresh merely because raw is on.
          computedAt: head.computed_at.toISOString(), stale: state !== "fresh" } : null };
    });
    return { instrumentId: row.id, symbol: row.symbol, rawEnabled, rawLatestOpenTimeUnix: rawLatest, expectedRawOpenTimeUnix: expectedRaw,
      rawWaiting: rawEnabled && (rawLatest === null || rawLatest < expectedRaw), rawRegistrationLagMs,
      job: job ? { id: job.id, status: job.status, phase: progress?.phase ?? null, cursorUnix: cursor!, goalUnix: progress?.started ? progress.goalUnix : null,
        admitted: progress?.admitted ?? false, error: job.error, updatedAt: job.updated_at.toISOString() } : null, timeframes };
  });
  return { version: 1 as const, control: "collection_targets" as const, checkedAt: new Date(now * 1000).toISOString(), timeframes: [...TIMEFRAMES],
    items, nextAfterInstrumentId: all.length > limit ? page.at(-1)!.id : null };
}
export type LiveOverview = Awaited<ReturnType<typeof getLiveOverview>>;

/** Shared derived-work reservation view. Raw work keeps its own admission; this reserves its inclusive ranges conservatively too. */
export async function aggregationBudget(db: Kysely<MarketDataDB>, limits: AggregationLimits) {
  const result = await sql<{ pending: string; reserved: string; rawReserved: string; derivedReserved: string; bytes: string }>`WITH reservations AS MATERIALIZED (SELECT
    (SELECT coalesce(sum(greatest(0,(CASE WHEN kind='live' THEN (checkpoint->'live'->>'goalUnix')::bigint ELSE effective_to_unix END)-cursor_unix)/60*${limits.estimatedBytesPerMinute}),0)
      FROM aggregation_jobs WHERE status IN ('queued','running') AND (kind IN ('history','repair')
        OR (kind='live' AND coalesce((checkpoint->'live'->>'admitted')::boolean,false)))) derived_reserved,
    (SELECT coalesce(sum((greatest(0,extract(epoch FROM (to_ts-from_ts))/60)+1)*${limits.estimatedBytesPerMinute}+4096),0)
      FROM backfill_jobs WHERE status IN ('queued','running','cancel_requested')) raw_reserved)
    SELECT
    (SELECT count(*)::text FROM aggregation_jobs WHERE status IN ('queued','running') AND (kind IN ('history','repair')
      OR (kind='live' AND coalesce((checkpoint->'live'->>'admitted')::boolean,false)))) pending,
    (derived_reserved+raw_reserved)::text reserved, raw_reserved::text "rawReserved", derived_reserved::text "derivedReserved",
    pg_database_size(current_database())::text bytes FROM reservations`.execute(db);
  return result.rows[0]!;
}
export interface AggregateReadInput {
  instrumentId: number; timeframe: Timeframe; fromUnix: number; toUnix: number;
  includePartial?: boolean; includeCurrent?: boolean; limit?: number; afterUnix?: number;
  /** Internal coverage-route projection; not a public candle-query flag. */
  includeEmptyCoverage?: boolean;
  cutoffUnix?: number; snapshot?: { epoch: string; revision: string };
}
export function validateTimeframes(values: readonly string[]): asserts values is Timeframe[] {
  if (!values.length || values.length > TIMEFRAMES.length || new Set(values).size !== values.length || values.some((tf) => !(TIMEFRAMES as readonly string[]).includes(tf)))
    throw new AggregationError("invalid_timeframes", "Choose unique supported aggregation timeframes");
}
export function validateRange(from: number, to: number): void {
  if (![from,to].every((value) => Number.isSafeInteger(value) && value >= 0 && value <= 4102444800 && value % 60 === 0) || from >= to)
    throw new AggregationError("invalid_range", "Expected a nonempty minute-aligned UTC range [fromUnix,toUnix) before 2100");
}
export function effectiveBounds(timeframes: readonly Timeframe[], from: number, to: number) {
  return { from: Math.min(...timeframes.map((tf) => bucketBounds(tf,from).openTimeUnix)),
    to: Math.max(...timeframes.map((tf) => bucketBounds(tf,to-60).endTimeUnix)) };
}
export function aggregationJobDto(row: Selectable<MarketDataDB["aggregation_jobs"]>) {
  return { id: row.id, instrumentId: row.instrument_id, kind: row.kind, timeframes: row.timeframes,
    fromUnix: Number(row.from_unix), toUnix: Number(row.to_unix), effectiveFromUnix: Number(row.effective_from_unix),
    effectiveToUnix: Number(row.effective_to_unix), cursorUnix: Number(row.cursor_unix), status: row.status, error: row.error,
    sourceEpoch: row.source_epoch, sourceGeneration: row.source_generation,
    createdAt: row.created_at.toISOString(), updatedAt: row.updated_at.toISOString() };
}
export async function createAggregationJob(db: Kysely<MarketDataDB>, input: HistoryAggregationInput, limits = DEFAULT_AGGREGATION_LIMITS) {
  validateRange(input.fromUnix,input.toUnix); validateTimeframes(input.timeframes);
  if (!input.idempotencyKey || input.idempotencyKey.length > 128) throw new AggregationError("invalid_idempotency_key", "idempotencyKey must contain 1..128 characters");
  const tfs = TIMEFRAMES.filter((tf) => input.timeframes.includes(tf));
  const hash = createHash("sha256").update(JSON.stringify([input.instrumentId,tfs,input.fromUnix,input.toUnix])).digest("hex");
  const bounds = effectiveBounds(tfs,input.fromUnix,input.toUnix);
  const admit = async (tx: Kysely<MarketDataDB>) => {
    await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
    const existing = await tx.selectFrom("aggregation_jobs").selectAll().where("idempotency_key","=",input.idempotencyKey).executeTakeFirst();
    if (existing) {
      if (existing.request_hash !== hash) throw new AggregationError("idempotency_conflict", "The idempotency key belongs to another request",409);
      return aggregationJobDto(existing);
    }
    if (!(await tx.selectFrom("instruments").select("id").where("id","=",input.instrumentId).executeTakeFirst()))
      throw new AggregationError("instrument_not_found","Instrument not found",404);
    if (input.idempotencyKey.startsWith(WINDOW_WARMUP) && !await tx.selectFrom("collection_targets").select("instrument_id")
      .where("instrument_id", "=", input.instrumentId).where("enabled", "=", true).executeTakeFirst())
      throw new AggregationError("collection_disabled", "Window warmup requires enabled live collection", 409);
    const b = await aggregationBudget(tx, limits);
    const minutes = (bounds.to-bounds.from)/60;
    // Both planners refill independently. Leave the last slot for delayed live work
    // even if history wins the admission lock immediately after each completion.
    if (limits.maxPendingJobs > 1 && Number(b.pending) === limits.maxPendingJobs - 1 &&
        (await sql`SELECT 1 FROM aggregation_jobs j JOIN collection_targets c USING(instrument_id)
          LEFT JOIN instrument_watermarks w USING(instrument_id)
          WHERE c.enabled AND j.kind='live' AND j.status='queued'
            AND NOT coalesce((checkpoint->'live'->>'admitted')::boolean,false)
            AND (checkpoint->'live'->>'phase' <> 'fresh' OR extract(epoch FROM w.latest_open_time)+60-j.cursor_unix > ${Math.max(120,limits.pageSize*60)})
          LIMIT 1`.execute(tx)).rows.length)
      throw new AggregationError("aggregation_capacity", "Waiting for live catch-up capacity",429);
    // History/repair must leave the configured catch-up lane free. Without a
    // reserve, queued historical work can hold every pending slot forever and
    // starve the live warm-up that the platform is waiting on.
    if (Number(b.pending) >= limits.maxPendingJobs - limits.liveReserveJobs || minutes > limits.maxWorkMinutes || Number(b.bytes)+Number(b.reserved)+minutes*limits.estimatedBytesPerMinute+limits.rawReserveBytes > limits.maxDatabaseBytes)
      throw new AggregationError("aggregation_capacity", "Aggregation admission is waiting for queue/disk capacity; raw disk reserve is protected",429);
    const targets=await sql<{n:string;known:boolean}>`SELECT count(distinct instrument_id)::text n,
      bool_or(instrument_id=${input.instrumentId}) known FROM aggregation_targets`.execute(tx);
    if(Number(targets.rows[0]!.n)>=limits.maxTargets&&!targets.rows[0]!.known)
      throw new AggregationError("target_limit","Aggregation instrument budget exceeded",429);
    const epoch = await tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
    const job = await tx.insertInto("aggregation_jobs").values({ id: randomUUID(), instrument_id: input.instrumentId,
      kind:"history", idempotency_key: input.idempotencyKey, request_hash: hash, timeframes:tfs,
      from_unix:String(input.fromUnix), to_unix:String(input.toUnix), effective_from_unix:String(bounds.from), effective_to_unix:String(bounds.to),
      cursor_unix:String(bounds.from), source_epoch:epoch.epoch, source_generation:null, lease_token:null, lease_until:null,error:null,
    }).returningAll().executeTakeFirstOrThrow();
    // Recording a series is not enabling its live updater.
    await tx.insertInto("aggregation_targets").values(tfs.map((tf) => ({instrument_id:input.instrumentId,timeframe:tf,enabled:false})))
      .onConflict((oc) => oc.columns(["instrument_id","timeframe"]).doNothing()).execute();
    return aggregationJobDto(job);
  };
  return db.isTransaction ? admit(db) : db.transaction().execute(admit);
}
export async function getAggregationJob(db: Kysely<MarketDataDB>, id: string) {
  const row = await db.selectFrom("aggregation_jobs").selectAll().where("id","=",id).executeTakeFirst();
  if (!row) throw new AggregationError("job_not_found","Aggregation job not found",404);
  return aggregationJobDto(row);
}
export async function listAggregationJobs(db: Kysely<MarketDataDB>, options: { instrumentId?: number; limit?: number } = {}) {
  let query = db.selectFrom("aggregation_jobs").selectAll().orderBy("created_at","desc").limit(Math.max(1,Math.min(options.limit ?? 100,100)));
  if (options.instrumentId !== undefined) query=query.where("instrument_id","=",options.instrumentId);
  return (await query.execute()).map(aggregationJobDto);
}
export async function cancelAggregationJob(db: Kysely<MarketDataDB>, id: string) {
  await db.transaction().execute(async (tx) => {
    const job = await tx.selectFrom("aggregation_jobs").selectAll().where("id","=",id).forUpdate().executeTakeFirst();
    if (!job) throw new AggregationError("job_not_found","Aggregation job not found",404);
    if (job.kind !== "history") throw new AggregationError("managed_job","Live jobs are managed through targets",409);
    await tx.updateTable("aggregation_jobs").set({status:"cancelled",lease_token:null,lease_until:null,updated_at:new Date()})
      .where("id","=",id).where("status","in",["queued","running"]).execute();
    await tx.deleteFrom("aggregation_fences").where("job_id","=",id).execute();
  });
  return getAggregationJob(db,id);
}
export async function listAggregationTargets(db: Kysely<MarketDataDB>, instrumentId?: number) {
  let query=db.selectFrom("aggregation_targets").selectAll().orderBy("instrument_id").orderBy("timeframe");
  if (instrumentId !== undefined) query=query.where("instrument_id","=",instrumentId);
  return (await query.execute()).map((row) => ({instrumentId:row.instrument_id,timeframe:row.timeframe,enabled:row.enabled,
    revision:row.revision,updatedAt:row.updated_at.toISOString()}));
}
export async function setAggregationTargets(db: Kysely<MarketDataDB>, targets: AggregationTargetInput[], limits = DEFAULT_AGGREGATION_LIMITS) {
  if (!targets.length || targets.length > limits.maxTargets*TIMEFRAMES.length) throw new AggregationError("target_limit","Invalid aggregation target count");
  const ids=[...new Set(targets.map((t) => t.instrumentId))].sort((a,b)=>a-b);
  if (new Set(targets.map((t)=>`${t.instrumentId}:${t.timeframe}`)).size!==targets.length) throw new AggregationError("duplicate_target","Duplicate aggregation target");
  for (const t of targets) validateTimeframes([t.timeframe]);
  await db.transaction().execute(async (tx)=>{
    await sql`SELECT pg_advisory_xact_lock(716243921)`.execute(tx);
    const instruments=await tx.selectFrom("instruments").select("id").where("id","in",ids).execute();
    if (instruments.length!==ids.length) throw new AggregationError("instrument_not_found","Instrument not found",404);
    const count=await tx.selectFrom("aggregation_targets").select(sql<string>`count(distinct instrument_id)::text`.as("n")).executeTakeFirstOrThrow();
    if (Number(count.n)+ids.length>limits.maxTargets) {
      const known=await tx.selectFrom("aggregation_targets").select("instrument_id").where("instrument_id","in",ids).distinct().execute();
      if (Number(count.n)+ids.length-known.length>limits.maxTargets) throw new AggregationError("target_limit","Aggregation instrument budget exceeded",429);
    }
    for (const t of [...targets].sort((a,b)=>a.instrumentId-b.instrumentId||a.timeframe.localeCompare(b.timeframe)))
      await tx.insertInto("aggregation_targets").values({instrument_id:t.instrumentId,timeframe:t.timeframe,enabled:t.enabled})
        .onConflict((oc)=>oc.columns(["instrument_id","timeframe"]).doUpdateSet({enabled:t.enabled,revision:sql`nextval('aggregation_generation_seq')`,updated_at:new Date()})).execute();
    // Invalidate ownership before returning. A stale worker cannot publish after
    // a disable/reconfigure, and settings never mutate raw collection targets.
    const jobs=await tx.updateTable("aggregation_jobs").set({status:"cancelled",lease_token:null,lease_until:null,updated_at:new Date()})
      .where("kind","=","live").where("instrument_id","in",ids).where("status","in",["queued","running"]).returning("id").execute();
    if (jobs.length) await tx.deleteFrom("aggregation_fences").where("job_id","in",jobs.map((j)=>j.id)).execute();
  });
  return listAggregationTargets(db,ids.length===1?ids[0]:undefined);
}
function aggregateDto(row: Selectable<AggregatedCandlesTable>, now: number, enabled: boolean, current: boolean) {
  const provenance=row.provenance&&typeof row.provenance==="object"&&!Array.isArray(row.provenance)
    ?row.provenance as Record<string,unknown>:{};
  const extremeTime=(key:"highTimeUnix"|"lowTimeUnix")=>Number.isSafeInteger(provenance[key])?Number(provenance[key]):null;
  return { instrumentId:row.instrument_id,timeframe:row.timeframe,openTimeUnix:Number(row.open_time_unix),endTimeUnix:Number(row.end_time_unix),
    candle:row.real_minutes ? {open:row.open,high:row.high,low:row.low,close:row.close,volume:row.volume,quoteTurnover:row.quote_turnover}:null,
    timeClosed:Number(row.end_time_unix)<=now,realComplete:row.real_minutes===row.expected_minutes,
    realMinutes:row.real_minutes,expectedMinutes:row.expected_minutes,dataThroughUnix:row.data_through_unix===null?null:Number(row.data_through_unix),
    maxMinuteUnix:row.max_minute_unix===null?null:Number(row.max_minute_unix),highTimeUnix:extremeTime("highTimeUnix"),lowTimeUnix:extremeTime("lowTimeUnix"),
    quality:row.quality,provenance:row.provenance,
    computedAt:row.computed_at.toISOString(),materializationAgeSeconds:Math.max(0,now-Math.floor(row.computed_at.getTime()/1000)),
    sourceLagSeconds:row.data_through_unix===null?null:Math.max(0,Math.min(now,Number(row.end_time_unix))-Number(row.data_through_unix)),
    revision:row.revision,current,liveEnabled:enabled,stale:current&&!enabled };
}
export async function readAggregateCandles(db: Kysely<MarketDataDB>, input: AggregateReadInput) {
  validateRange(input.fromUnix,input.toUnix);validateTimeframes([input.timeframe]);
  const now=Math.floor(Date.now()/1000),cutoff=input.cutoffUnix??now;
  if (!Number.isSafeInteger(cutoff)||cutoff<0||cutoff>now) throw new AggregationError("invalid_cutoff","cutoffUnix must not be in the future");
  // A past partial/head is NOT reconstructed from a newer materialization.
  // Callers needing intrabucket historical cutoffs must freeze/reduce raw 1m.
  if (cutoff<now&&(input.includeCurrent||input.includePartial)) throw new AggregationError("cutoff_requires_raw_snapshot","Past partial cutoffs require reconstruction from a frozen raw snapshot",409);
  const limit=Math.max(1,Math.min(input.limit??1000,5000));
  return db.transaction().setIsolationLevel("repeatable read").execute(async(tx)=>{
    if(!(await tx.selectFrom("instruments").select("id").where("id","=",input.instrumentId).executeTakeFirst()))
      throw new AggregationError("instrument_not_found","Instrument not found",404);
    const epoch=await tx.selectFrom("candle_source_identity").select("epoch").where("id","=",1).executeTakeFirstOrThrow();
    const base=tx.selectFrom("aggregated_candles").where("instrument_id","=",input.instrumentId).where("timeframe","=",input.timeframe)
      .where("open_time_unix",">=",String(input.fromUnix)).where("open_time_unix","<",String(input.toUnix));
    const revision=await base.select(sql<string>`coalesce(max(revision),0)::text`.as("revision")).executeTakeFirstOrThrow();
    const snapshot={epoch:epoch.epoch,revision:revision.revision};
    if(input.snapshot&&(input.snapshot.epoch!==snapshot.epoch||input.snapshot.revision!==snapshot.revision))
      throw new AggregationError("aggregate_snapshot_changed","Saved aggregate range changed; restart pagination or retain your frozen input",409);
    let query=base.selectAll().where("end_time_unix","<=",String(cutoff));
    if (!input.includePartial) query=query.whereRef("real_minutes","=","expected_minutes");
    if (!input.includeEmptyCoverage) query=query.where("real_minutes",">",0);
    if (input.afterUnix!==undefined) query=query.where("open_time_unix",">",String(input.afterUnix));
    const all=await query.orderBy("open_time_unix").limit(limit+1).execute();
    const page=all.slice(0,limit),target=await tx.selectFrom("aggregation_targets").select("enabled").where("instrument_id","=",input.instrumentId).where("timeframe","=",input.timeframe).executeTakeFirst();
    const heads=input.includeCurrent ? await tx.selectFrom("aggregation_heads").selectAll().where("instrument_id","=",input.instrumentId).where("timeframe","=",input.timeframe)
      .where("open_time_unix",">=",String(input.fromUnix)).where("open_time_unix","<",String(input.toUnix)).execute():[];
    return {candles:page.map((row)=>aggregateDto(row,now,target?.enabled??false,false)),
      heads:heads.map((row)=>aggregateDto(row,now,target?.enabled??false,true)),snapshot,
      nextCursorUnix:all.length>limit?Number(page.at(-1)!.open_time_unix):null,checkedAt:new Date().toISOString()};
  });
}
export async function getAggregationStatus(db: Kysely<MarketDataDB>, instrumentId?: number) {
  const where=instrumentId===undefined?sql``:sql`WHERE instrument_id=${instrumentId}`;
  const result=await sql<{pendingJobs:string;dirtyInstruments:string;dirtyBytes:string;oldestDirtyAt:Date|null}>`SELECT
    (SELECT count(*)::text FROM aggregation_jobs ${instrumentId===undefined?sql`WHERE`:sql`WHERE instrument_id=${instrumentId} AND`} status IN ('queued','running')) AS "pendingJobs",
    (SELECT count(*)::text FROM aggregation_dirty ${where}) AS "dirtyInstruments",
    (SELECT coalesce(sum(pg_column_size(spans)),0)::text FROM aggregation_dirty ${where}) AS "dirtyBytes",
    (SELECT min(updated_at) FROM aggregation_dirty ${where}) AS "oldestDirtyAt"`.execute(db);
  const row=result.rows[0]!;
  return {pendingJobs:Number(row.pendingJobs),dirtyInstruments:Number(row.dirtyInstruments),dirtyBytes:Number(row.dirtyBytes),
    oldestDirtyAt:row.oldestDirtyAt?.toISOString()??null,targets:await listAggregationTargets(db,instrumentId)};
}
