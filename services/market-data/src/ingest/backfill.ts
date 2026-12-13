import { sql, type Kysely } from "kysely";
import type { MarketDataDB, BackfillJobStatus } from "../db/schema.js";
import { insertCandles } from "../storage/candles.js";
import { getCoverage, type Coverage } from "../storage/coverage.js";
import { getNoTradeRanges, insertNoTradeVerification, subtractRanges, uncoveredRanges } from "../storage/verifications.js";
import type { BybitClient } from "./bybit.js";

const MINUTE_MS = 60_000;
export const ACTIVE_STATUSES: BackfillJobStatus[] = ["queued", "running", "cancel_requested"];
const DEFAULT_CHUNK_MINUTES = 1440;
const MAX_CHUNK_FAILURES = 3;

export interface BackfillRequest {
  instrumentId: number;
  fromTs: Date;
  toTs: Date;
  requestedBy: string;
}

export interface BackfillAdmissionLimits {
  maxPendingJobs: number;
  maxWorkMinutes: number;
  maxDatabaseBytes: number;
  estimatedBytesPerWorkMinute: number;
}

export const DEFAULT_BACKFILL_ADMISSION_LIMITS: BackfillAdmissionLimits = {
  maxPendingJobs: 100,
  maxWorkMinutes: 2_635_200,
  maxDatabaseBytes: 100 * 1024 ** 3,
  estimatedBytesPerWorkMinute: 512,
};

export class BackfillAdmissionError extends Error {
  constructor(
    readonly resource: "queue_jobs" | "work_minutes" | "database_bytes",
    readonly limit: number,
    readonly requested: number,
  ) {
    super(`backfill ${resource} limit exceeded: requested ${requested}, limit ${limit}`);
  }
}

/** Exact saved-only work count: union markers and let real candles win. This
 * does not change legacy coverage API semantics or allocate missing minutes. */
export async function missingBackfillMinutes(
  db: Kysely<MarketDataDB>, instrumentId: number, fromTs: Date, toTs: Date,
): Promise<number> {
  const from = fromTs.getTime() / 1000, to = toTs.getTime() / 1000 + 60;
  const result = await sql<{ missing: string }>`WITH markers AS (
    SELECT coalesce(range_agg(int8range(greatest(${from}::bigint,extract(epoch FROM from_ts)::bigint),
      least(${to}::bigint,extract(epoch FROM to_ts)::bigint+60),'[)')),'{}'::int8multirange) spans
    FROM gap_verifications WHERE instrument_id=${instrumentId} AND kind='no_trade'
      AND from_ts<to_timestamp(${to}) AND to_ts>=to_timestamp(${from})
  ), real AS (
    SELECT count(*) n,count(*) FILTER (WHERE m.spans @> extract(epoch FROM c.open_time)::bigint) overlap
    FROM candles c CROSS JOIN markers m WHERE c.instrument_id=${instrumentId} AND c.open_time>=${fromTs} AND c.open_time<=${toTs}
  ) SELECT (${(to-from)/60}::bigint-real.n-
    (SELECT coalesce(sum((upper(r)-lower(r))/60),0) FROM markers,LATERAL unnest(spans) r)+real.overlap)::text missing FROM real`.execute(db);
  const missing = Number(result.rows[0]!.missing);
  if (!Number.isSafeInteger(missing) || missing < 0) throw new Error("Invalid saved raw work count");
  return missing;
}

export async function requestBackfill(
  db: Kysely<MarketDataDB>,
  request: BackfillRequest,
  limits: BackfillAdmissionLimits = DEFAULT_BACKFILL_ADMISSION_LIMITS,
  /** Trusted internal inspection for these exact inputs, never an API field. */
  inspectedWorkMinutes?: number,
): Promise<number> {
  const admit = async (tx: Kysely<MarketDataDB>, workMinutes?: number): Promise<number | null> => {
    await sql`select pg_advisory_xact_lock(72423413)`.execute(tx);
    const existing = await tx
      .selectFrom("backfill_jobs")
      .where("instrument_id", "=", request.instrumentId)
      .where("status", "in", ACTIVE_STATUSES)
      .where("from_ts", "<=", request.fromTs)
      .where("to_ts", ">=", request.toTs)
      .orderBy("id", "asc")
      .limit(1)
      .selectAll()
      .executeTakeFirst();

    if (existing) {
      const requestedBy = existing.requested_by.includes(request.requestedBy)
        ? existing.requested_by
        : [...existing.requested_by, request.requestedBy];
      await tx.updateTable("backfill_jobs").set({
        requested_by: requestedBy,
        status: existing.status === "cancel_requested" ? "queued" : existing.status,
        updated_at: new Date(),
      }).where("id", "=", existing.id).execute();
      return existing.id;
    }

    const count = await tx.selectFrom("backfill_jobs").select((eb) => eb.fn.countAll<string>().as("n"))
      .where("status", "in", ACTIVE_STATUSES).executeTakeFirstOrThrow();
    const requestedJobs = Number(count.n) + 1;
    if (requestedJobs > limits.maxPendingJobs) {
      throw new BackfillAdmissionError("queue_jobs", limits.maxPendingJobs, requestedJobs);
    }

    // No source scan under this global lock. An initial cheap transaction can
    // coalesce active work without inspecting it at all; new work is inspected
    // outside admission and then rechecks covering jobs and every capacity cap.
    if (workMinutes === undefined) return null;
    if (!Number.isSafeInteger(workMinutes) || workMinutes < 0) throw new Error("Invalid inspected backfill work count");
    if (workMinutes > limits.maxWorkMinutes) {
      throw new BackfillAdmissionError("work_minutes", limits.maxWorkMinutes, workMinutes);
    }

    const size = await sql<{ bytes: string }>`select pg_database_size(current_database())::text as bytes`.execute(tx);
    const databaseBytes = Number(size.rows[0]?.bytes ?? 0);
    const active = await tx.selectFrom("backfill_jobs")
      .select(["from_ts", "to_ts"])
      .where("status", "in", ACTIVE_STATUSES)
      .execute();
    const reservedBytes = active.reduce((sum, job) => sum
      + ((job.to_ts.getTime() - job.from_ts.getTime()) / MINUTE_MS + 1)
      * limits.estimatedBytesPerWorkMinute + 4096, 0);
    const requestedBytes = databaseBytes + reservedBytes
      + workMinutes * limits.estimatedBytesPerWorkMinute + 4096;
    if (!Number.isSafeInteger(requestedBytes) || requestedBytes > limits.maxDatabaseBytes) {
      throw new BackfillAdmissionError("database_bytes", limits.maxDatabaseBytes, requestedBytes);
    }

    const created = await tx.insertInto("backfill_jobs").values({
      instrument_id: request.instrumentId,
      from_ts: request.fromTs,
      to_ts: request.toTs,
      status: "queued",
      requested_by: [request.requestedBy],
    }).returning("id").executeTakeFirstOrThrow();
    return created.id;
  };
  const admission = (workMinutes?: number) => db.isTransaction ? admit(db, workMinutes)
    : db.transaction().execute((tx) => admit(tx, workMinutes));
  // A caller-owned transaction cannot release an advisory xact lock midway.
  // Plans pass their existing local inspection; other transactional callers
  // inspect before entering admission rather than acquiring the lock first.
  const initialWork = inspectedWorkMinutes ?? (db.isTransaction
    ? await missingBackfillMinutes(db, request.instrumentId, request.fromTs, request.toTs) : undefined);
  const first = await admission(initialWork);
  if (first !== null) return first;
  const workMinutes = await missingBackfillMinutes(db, request.instrumentId, request.fromTs, request.toTs);
  const admitted = await admission(workMinutes);
  if (admitted === null) throw new Error("Backfill admission lost its inspected work count");
  return admitted;
}

export async function cancelBackfillRequest(
  db: Kysely<MarketDataDB>,
  jobId: number,
  requestedBy: string,
): Promise<void> {
  const cancel = async (tx: Kysely<MarketDataDB>) => {
    await sql`select pg_advisory_xact_lock(72423413)`.execute(tx);
    const job = await tx.selectFrom("backfill_jobs").where("id", "=", jobId).forUpdate().selectAll().executeTakeFirstOrThrow();
    if (!ACTIVE_STATUSES.includes(job.status) || !job.requested_by.includes(requestedBy)) return;
    const remaining = job.requested_by.filter((client) => client !== requestedBy);
    await tx.updateTable("backfill_jobs").set({
      requested_by: remaining, status: remaining.length === 0 ? "cancel_requested" : job.status, updated_at: new Date(),
    }).where("id", "=", jobId).execute();
  };
  if (db.isTransaction) await cancel(db);
  else await db.transaction().execute(cancel);
}

export interface BackfillWorkerDeps {
  db: Kysely<MarketDataDB>;
  client: BybitClient;
  chunkMinutes?: number;
  canRunHistory?: () => boolean;
  signal?: AbortSignal;
}

export interface MissingInterval {
  startMs: number;
  endMs: number;
}

/**
 * Computes minute ranges inside [fromMs, toMs] that are not covered by the
 * instrument's stored history, so already stored minutes are never refetched.
 */
export function missingIntervals(
  coverage: Coverage,
  fromMs: number,
  toMs: number,
): MissingInterval[] {
  const covered = coverage.intervals
    .map((interval) => ({
      start: new Date(interval.start).getTime(),
      end: new Date(interval.end).getTime(),
    }))
    .sort((a, b) => a.start - b.start);

  const missing: MissingInterval[] = [];
  let cursor = fromMs;

  for (const interval of covered) {
    if (interval.end < cursor || interval.start > toMs) {
      continue;
    }
    if (interval.start > cursor) {
      missing.push({
        startMs: cursor,
        endMs: Math.min(interval.start - MINUTE_MS, toMs),
      });
    }
    cursor = Math.max(cursor, interval.end + MINUTE_MS);
    if (cursor > toMs) {
      return missing;
    }
  }

  if (cursor <= toMs) {
    missing.push({ startMs: cursor, endMs: toMs });
  }
  return missing;
}

/**
 * Processes at most one queued backfill job. Returns true when a job was
 * picked up (regardless of final status), false when the queue is empty.
 */
export async function runBackfillJobOnce(deps: BackfillWorkerDeps): Promise<boolean> {
  if (deps.signal?.aborted) return false;
  const { db, client } = deps;
  const chunkMinutes = deps.chunkMinutes ?? DEFAULT_CHUNK_MINUTES;

  const job = await db
    .selectFrom("backfill_jobs")
    .where("status", "in", ["queued", "cancel_requested"])
    .orderBy("id", "asc")
    .limit(1)
    .selectAll()
    .executeTakeFirst();
  if (!job) {
    return false;
  }

  if (job.status === "cancel_requested" && job.requested_by.length === 0) {
    await db
      .updateTable("backfill_jobs")
      .set({ status: "cancelled", updated_at: new Date() })
      .where("id", "=", job.id)
      .execute();
    return true;
  }

  if (deps.canRunHistory?.() === false) return false;
  const claimed = await db
    .updateTable("backfill_jobs")
    .set({ status: "running", updated_at: new Date() })
    .where("id", "=", job.id)
    .where("status", "=", "queued")
    .executeTakeFirst();
  if (!claimed.numUpdatedRows) return false;

  const instrument = await db
    .selectFrom("instruments")
    .innerJoin("exchanges", "exchanges.id", "instruments.exchange_id")
    .where("instruments.id", "=", job.instrument_id)
    .select(["exchanges.code as exchange", "instruments.symbol as symbol"])
    .executeTakeFirstOrThrow();

  const verified = await getNoTradeRanges(db, job.instrument_id, job.from_ts, job.to_ts);

  let cursorMs =
    job.checkpoint_ts !== null
      ? job.checkpoint_ts.getTime() + MINUTE_MS
      : job.from_ts.getTime();
  const endMs = job.to_ts.getTime();
  let chunkFailures = 0;
  let earliestPendingMs: number | null = null;

  const requeue = () => db.updateTable("backfill_jobs").set({ status: "queued", updated_at: new Date() })
    .where("id", "=", job.id).where("status", "=", "running").execute();
  while (cursorMs <= endMs) {
    if (deps.signal?.aborted || deps.canRunHistory?.() === false) {
      await requeue();
      return false;
    }
    const fresh = await db
      .selectFrom("backfill_jobs")
      .where("id", "=", job.id)
      .select(["status", "requested_by"])
      .executeTakeFirstOrThrow();
    if (fresh.status === "cancel_requested" && fresh.requested_by.length === 0) {
      await db
        .updateTable("backfill_jobs")
        .set({ status: "cancelled", updated_at: new Date() })
        .where("id", "=", job.id)
        .execute();
      return true;
    }

    const chunkEndMs = Math.min(endMs, cursorMs + (chunkMinutes - 1) * MINUTE_MS);
    try {
      const coverage = await getCoverage(db, job.instrument_id);
      let missing = missingIntervals(coverage, cursorMs, chunkEndMs)
        .map((gap) => ({ fromMs: gap.startMs, toMs: gap.endMs }));
      if (verified.length > 0) missing = subtractRanges(missing, verified);
      for (const gap of missing) {
        const bars = await client.fetchClosedBars(
          instrument.symbol,
          gap.fromMs,
          gap.toMs,
          { signal: deps.signal },
        );
        await insertCandles(
          db,
          job.instrument_id,
          bars.map((bar) => ({
            openTime: bar.openTime,
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: bar.volume,
            quoteTurnover: bar.quoteTurnover,
          })),
        );
        for (const range of uncoveredRanges(gap.fromMs, gap.toMs, bars.map((bar) => bar.openTime))) {
          // A just-closed missing result can be publication lag, not no-trade.
          const cutoff = client.closedMinuteStartMs - 2 * MINUTE_MS;
          if (range.toMs > cutoff) earliestPendingMs = Math.min(earliestPendingMs ?? Infinity, Math.max(range.fromMs, cutoff + MINUTE_MS));
          if (range.fromMs > cutoff) continue;
          await insertNoTradeVerification(db, {
            instrumentId: job.instrument_id,
            fromTs: new Date(range.fromMs),
            toTs: new Date(Math.min(range.toMs, cutoff)),
            source: "download",
          });
        }
      }
      cursorMs = chunkEndMs + MINUTE_MS;
      chunkFailures = 0;
      await db
        .updateTable("backfill_jobs")
        .set({ checkpoint_ts: new Date(chunkEndMs), updated_at: new Date() })
        .where("id", "=", job.id)
        .execute();
    } catch (error) {
      if (deps.signal?.aborted) {
        await requeue();
        return false;
      }
      chunkFailures += 1;
      if (chunkFailures > MAX_CHUNK_FAILURES) {
        await db
          .updateTable("backfill_jobs")
          .set({
            status: "failed",
            error: error instanceof Error ? error.message : String(error),
            updated_at: new Date(),
          })
          .where("id", "=", job.id)
          .execute();
        return true;
      }
    }
  }

  await db
    .updateTable("backfill_jobs")
    .set({ status: "done", checkpoint_ts: job.to_ts, updated_at: new Date() })
    .where("id", "=", job.id)
    .execute();
  if (job.requested_by.includes("continuous")) {
    // Recheck the last two minutes even on checkpoint-only restart: a crash
    // after checkpoint commit must not forget publication-lag absence.
    const recheckFrom = Math.max(job.from_ts.getTime(), endMs - MINUTE_MS);
    const recent = await db.selectFrom("candles").select("open_time").where("instrument_id", "=", job.instrument_id)
      .where("open_time", ">=", new Date(recheckFrom)).where("open_time", "<=", job.to_ts).execute();
    const noTrade = await getNoTradeRanges(db, job.instrument_id, new Date(recheckFrom), job.to_ts);
    const unresolved = subtractRanges(uncoveredRanges(recheckFrom, endMs, recent.map((row) => row.open_time)), noTrade);
    if (unresolved[0]) earliestPendingMs = Math.min(earliestPendingMs ?? Infinity, unresolved[0].fromMs);
    await db.updateTable("collection_targets").set({ tail_next_ts: new Date(earliestPendingMs ?? endMs + MINUTE_MS) })
      .where("instrument_id", "=", job.instrument_id)
      .where("tail_next_ts", ">=", job.from_ts).where("tail_next_ts", "<=", job.to_ts).execute();
  }
  return true;
}
