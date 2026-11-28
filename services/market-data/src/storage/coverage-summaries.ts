import { sql, type Kysely } from "kysely";
import type { MarketDataDB } from "../db/schema.js";
import { ensureWatermarks } from "./watermarks.js";

const PAGE_ROWS = 10_000;

/** Called only with instrument watermarks already locked by the add-only writer.
 * Count RETURNING rows, never offered observations, duplicates or conflicts.
 * A building summary owns exactly (-infinity, candle_cursor]; later inserts
 * belong to a future page. Published last-good columns survive a rebuild. */
export async function recordCoverageInserts(
  db: Kysely<MarketDataDB>, rows: { instrument_id: number; open_time: Date }[],
): Promise<void> {
  if (!rows.length) return;
  // A revision discontinuity (including an old writer during bootstrap) cannot
  // be healed by blessing the next delta. Keep last-good values and recount.
  await sql`UPDATE coverage_summaries s SET build_complete = false, candle_cursor = NULL, verification_cursor = 0,
    build_total = 0, build_first = NULL, build_last = NULL, build_verified = 0,
    build_revision = h.revision, build_updated_at = statement_timestamp()
    FROM candle_insert_heads h WHERE s.instrument_id = h.instrument_id
      AND s.instrument_id = ANY(${[...new Set(rows.map((row) => row.instrument_id))]}::int[])
      AND CASE WHEN s.build_complete THEN s.source_revision ELSE s.build_revision END
        IS DISTINCT FROM h.revision - 1`.execute(db);
  await sql`WITH added AS (
    SELECT k.id, count(*) FILTER (WHERE s.build_complete OR k.at <= s.candle_cursor) AS n,
      min(k.at) FILTER (WHERE s.build_complete OR k.at <= s.candle_cursor) AS first,
      max(k.at) FILTER (WHERE s.build_complete OR k.at <= s.candle_cursor) AS last
    FROM jsonb_to_recordset(${JSON.stringify(rows.map((row) => ({ id: row.instrument_id, at: row.open_time.toISOString() })))}::jsonb)
      AS k(id integer, at timestamptz)
    JOIN coverage_summaries s ON s.instrument_id = k.id GROUP BY k.id
  ) UPDATE coverage_summaries s SET
    build_total = s.build_total + a.n, build_first = least(s.build_first, a.first), build_last = greatest(s.build_last, a.last),
    build_revision = h.revision,
    total_candles = CASE WHEN s.build_complete THEN s.total_candles + a.n ELSE s.total_candles END,
    first_minute = CASE WHEN s.build_complete THEN least(s.first_minute, a.first) ELSE s.first_minute END,
    last_minute = CASE WHEN s.build_complete THEN greatest(s.last_minute, a.last) ELSE s.last_minute END,
    source_revision = CASE WHEN s.build_complete THEN h.revision ELSE s.source_revision END,
    updated_at = CASE WHEN s.build_complete THEN statement_timestamp() ELSE s.updated_at END
    FROM added a, candle_insert_heads h WHERE s.instrument_id = a.id AND h.instrument_id = a.id`.execute(db);
}

/** One bounded instrument page/transaction, all scratch data stays in Postgres.
 * Lock order is writer-compatible watermark -> summary. READ COMMITTED obtains
 * the page snapshot AFTER both locks, so a concurrent writer is either included
 * in the page or applies its prefix delta after commit, never both/neither.
 * Final empty-page publication holds those locks too. No global history scan. */
export async function buildCoverageSummaryPage(
  db: Kysely<MarketDataDB>, instrumentId: number, pageRows = PAGE_ROWS,
): Promise<boolean> {
  if (!Number.isInteger(pageRows) || pageRows < 1 || pageRows > PAGE_ROWS) throw new Error("invalid coverage page size");
  return db.transaction().execute(async (tx) => {
    await sql`SELECT set_config('statement_timeout', '2000', true), set_config('lock_timeout', '250', true),
      set_config('idle_in_transaction_session_timeout', '5000', true)`.execute(tx);
    await ensureWatermarks(tx, [instrumentId]);
    await tx.selectFrom("instrument_watermarks").select("instrument_id").where("instrument_id", "=", instrumentId).forUpdate().executeTakeFirstOrThrow();
    let head = await tx.selectFrom("coverage_summaries").selectAll().where("instrument_id", "=", instrumentId).forUpdate().executeTakeFirstOrThrow();
    if (head.build_complete) return true;
    const { revision } = await tx.selectFrom("candle_insert_heads").select("revision").where("instrument_id", "=", instrumentId).executeTakeFirstOrThrow();
    if (head.build_revision !== revision) {
      // An unaccounted canonical insert may be behind either saved cursor.
      // Reset only scratch state, then read one bounded page from the start.
      head = await tx.updateTable("coverage_summaries").set({
        build_revision: revision, candle_cursor: null, verification_cursor: "0",
        build_total: "0", build_first: null, build_last: null, build_verified: "0",
        build_updated_at: sql<Date>`statement_timestamp()`,
      }).where("instrument_id", "=", instrumentId).returningAll().executeTakeFirstOrThrow();
    }
    const result = await sql<{ complete: boolean }>`WITH candle_page AS MATERIALIZED (
      SELECT open_time FROM candles WHERE instrument_id = ${instrumentId}
        AND open_time > coalesce(${head.candle_cursor}::timestamptz, '-infinity'::timestamptz)
      ORDER BY open_time LIMIT ${pageRows}
    ), c AS (
      SELECT count(*) AS n, min(open_time) AS first, max(open_time) AS last FROM candle_page
    ), verification_page AS MATERIALIZED (
      SELECT id, kind, from_ts, to_ts FROM gap_verifications WHERE instrument_id = ${instrumentId}
        AND id > ${head.verification_cursor}::bigint ORDER BY id LIMIT ${pageRows}
    ), v AS (
      SELECT count(*) AS n, max(id) AS last,
        coalesce(sum(CASE WHEN kind = 'no_trade' THEN floor(extract(epoch FROM (to_ts - from_ts)) / 60) + 1 ELSE 0 END), 0) AS minutes
      FROM verification_page
    ) UPDATE coverage_summaries s SET
      build_total = s.build_total + c.n, build_first = least(s.build_first, c.first), build_last = greatest(s.build_last, c.last),
      candle_cursor = coalesce(c.last, s.candle_cursor), verification_cursor = coalesce(v.last, s.verification_cursor),
      build_verified = s.build_verified + v.minutes, build_updated_at = statement_timestamp(),
      build_complete = c.n < ${pageRows} AND v.n < ${pageRows},
      first_minute = CASE WHEN c.n < ${pageRows} AND v.n < ${pageRows} THEN least(s.build_first, c.first) ELSE s.first_minute END,
      last_minute = CASE WHEN c.n < ${pageRows} AND v.n < ${pageRows} THEN greatest(s.build_last, c.last) ELSE s.last_minute END,
      total_candles = CASE WHEN c.n < ${pageRows} AND v.n < ${pageRows} THEN s.build_total + c.n ELSE s.total_candles END,
      verified_minutes = CASE WHEN c.n < ${pageRows} AND v.n < ${pageRows} THEN s.build_verified + v.minutes ELSE s.verified_minutes END,
      source_revision = CASE WHEN c.n < ${pageRows} AND v.n < ${pageRows} THEN s.build_revision ELSE s.source_revision END,
      updated_at = CASE WHEN c.n < ${pageRows} AND v.n < ${pageRows} THEN statement_timestamp() ELSE s.updated_at END
      FROM c, v WHERE s.instrument_id = ${instrumentId}
      RETURNING s.build_complete AS complete`.execute(tx);
    if (!result.rows[0]) throw new Error("coverage summary source head missing");
    return result.rows[0].complete;
  });
}

/** Service-owned single background page at a time, independent of exchange
 * ingest. No retained catalogue/history; timer and in-flight query drain on stop.
 * Fair ID cursor also advances after errors so one broken row cannot starve all.
 */
export function startCoverageSummaryBuilder(
  db: Kysely<MarketDataDB>, onError: (error: unknown, instrumentId: number | null) => void,
): { stop(): Promise<void> } {
  let stopped = false;
  let after = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let running: Promise<void> | undefined;
  const tick = async () => {
    let id: number | null = null;
    let delay = 100;
    try {
      let row = await db.selectFrom("coverage_summaries").select("instrument_id").where("build_complete", "=", false)
        .where("instrument_id", ">", after).orderBy("instrument_id").limit(1).executeTakeFirst();
      if (!row && after !== 0) {
        after = 0;
        row = await db.selectFrom("coverage_summaries").select("instrument_id").where("build_complete", "=", false)
          .orderBy("instrument_id").limit(1).executeTakeFirst();
      }
      if (row && !stopped) {
        id = row.instrument_id; after = id;
        await buildCoverageSummaryPage(db, id);
      } else delay = 5000;
    } catch (error) { delay = 5000; onError(error, id); }
    if (!stopped) timer = setTimeout(start, delay);
  };
  const start = () => { running = tick(); };
  timer = setTimeout(start, 0);
  return { stop: async () => { stopped = true; clearTimeout(timer); await running; } };
}
