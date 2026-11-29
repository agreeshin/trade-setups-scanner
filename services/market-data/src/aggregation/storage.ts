import { createHash, randomUUID } from "node:crypto";
import { sql, type Kysely, type Selectable } from "kysely";
import type { AggregatedCandlesTable, MarketDataDB } from "../db/schema.js";
import { TIMEFRAMES, bucketBounds, type Timeframe } from "./model.js";

export interface AggregationLimits {
  pageSize: number; maxPendingJobs: number; maxWorkMinutes: number;
  maxDatabaseBytes: number; rawReserveBytes: number; estimatedBytesPerMinute: number;
  statementTimeoutMs: number; leaseMs: number; tickMs: number; maxTargets: number;
}
export const DEFAULT_AGGREGATION_LIMITS: AggregationLimits = {
  pageSize: 1000, maxPendingJobs: 100, maxWorkMinutes: 5_270_400,
  maxDatabaseBytes: 100 * 1024 ** 3, rawReserveBytes: 5 * 1024 ** 3,
  estimatedBytesPerMinute: 512, statementTimeoutMs: 5000, leaseMs: 30_000, tickMs: 1000, maxTargets: 4096,
};
export class AggregationError extends Error {
  constructor(public readonly code: string, message: string, public readonly statusCode = 400) { super(message); }
}
export interface HistoryAggregationInput {
  instrumentId: number; timeframes: Timeframe[]; fromUnix: number; toUnix: number; idempotencyKey: string;
}
export interface AggregationTargetInput { instrumentId: number; timeframe: Timeframe; enabled: boolean }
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
    const budget = await sql<{ pending: string; reserved: string; bytes: string }>`SELECT
      (SELECT count(*) FROM aggregation_jobs WHERE kind='history' AND status IN ('queued','running'))::text pending,
      ((SELECT coalesce(sum(greatest(0,effective_to_unix-cursor_unix)/60*${limits.estimatedBytesPerMinute}),0) FROM aggregation_jobs WHERE kind IN ('history','repair') AND status IN ('queued','running'))+
       (SELECT coalesce(sum(greatest(0,extract(epoch FROM (to_ts-from_ts))/60)*${limits.estimatedBytesPerMinute}),0) FROM backfill_jobs WHERE status IN ('queued','running','cancel_requested')))::text reserved,
      pg_database_size(current_database())::text bytes`.execute(tx);
    const b = budget.rows[0]!;
    const minutes = (bounds.to-bounds.from)/60;
    if (Number(b.pending) >= limits.maxPendingJobs || minutes > limits.maxWorkMinutes || Number(b.bytes)+Number(b.reserved)+minutes*limits.estimatedBytesPerMinute+limits.rawReserveBytes > limits.maxDatabaseBytes)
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
  return { instrumentId:row.instrument_id,timeframe:row.timeframe,openTimeUnix:Number(row.open_time_unix),endTimeUnix:Number(row.end_time_unix),
    candle:row.real_minutes ? {open:row.open,high:row.high,low:row.low,close:row.close,volume:row.volume,quoteTurnover:row.quote_turnover}:null,
    timeClosed:Number(row.end_time_unix)<=now,realComplete:row.real_minutes===row.expected_minutes,
    realMinutes:row.real_minutes,expectedMinutes:row.expected_minutes,dataThroughUnix:row.data_through_unix===null?null:Number(row.data_through_unix),
    maxMinuteUnix:row.max_minute_unix===null?null:Number(row.max_minute_unix),quality:row.quality,provenance:row.provenance,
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
