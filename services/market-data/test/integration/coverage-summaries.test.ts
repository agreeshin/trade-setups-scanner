import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql, type Kysely } from "kysely";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { buildApp } from "../../src/app.js";
import { ensureInstrument } from "../../src/storage/instruments.js";
import { insertCandles } from "../../src/storage/candles.js";
import { getCoverageSummaries } from "../../src/storage/coverage.js";
import { buildCoverageSummaryPage } from "../../src/storage/coverage-summaries.js";
import { ensureMonthPartitions } from "../../src/storage/partitions.js";
import { recordCanonicalInserts } from "../../src/storage/read-guards.js";

const url = process.env.AGGREGATION_TEST_DATABASE_URL ?? process.env.TEST_DATABASE_URL;
const at = (n: number) => new Date(Date.UTC(2024, 1, 5) + n * 60_000);
const candle = (n: number, close = "1") => ({ openTime: at(n), open: close, high: close, low: close, close, volume: "1", quoteTurnover: "1" });

describe.skipIf(!url)("deployed coverage summary compatibility", () => {
  const schema = `coverage_summary_${randomUUID().replaceAll("-", "")}`;
  let root: Kysely<MarketDataDB>, db: Kysely<MarketDataDB>, legacy: number;
  let saved: unknown;
  const instrument = () => ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: `SUMMARY${randomUUID().replaceAll("-", "")}` });
  const summary = async (id: number) => (await getCoverageSummaries(db)).find((row) => row.instrumentId === id)!;
  async function finish(id: number) {
    for (let n = 0; n < 12; n++) if (await buildCoverageSummaryPage(db, id, 2)) return;
    throw new Error("bounded summary fixture did not finish");
  }
  beforeAll(async () => {
    root = createDb(url!); await sql`CREATE SCHEMA ${sql.id(schema)}`.execute(root);
    const scoped = new URL(url!); scoped.searchParams.set("options", `-c search_path=${schema}`); db = createDb(scoped.toString());
    const migrator = createMigrator(db);
    let migration = await migrator.migrateTo("006_canonical_insert_journal");
    if (migration.error) throw new Error("legacy fixture migration failed", { cause: migration.error });
    legacy = await instrument();
    await ensureMonthPartitions(db, at(0), at(6));
    // The pre-007 writer has no summary table to update. Seed its canonical
    // INSERT/RETURNING + insertion journal behavior explicitly, not a new API.
    await db.transaction().execute(async (tx) => {
      const rows = await tx.insertInto("candles").values([0, 2, 4, 6].map((n) => ({ instrument_id: legacy, open_time: at(n),
        open: "1", high: "1", low: "1", close: "1", volume: "1", quote_turnover: "1", source: "bybit" })))
        .returning(["instrument_id", "open_time"]).execute();
      await recordCanonicalInserts(tx, rows);
    });
    await db.insertInto("gap_verifications").values({ instrument_id: legacy, from_ts: at(1), to_ts: at(1), kind: "no_trade", source: "repair" }).execute();
    migration = await migrator.migrateTo("007_coverage_summaries");
    if (migration.error) throw new Error("deployed coverage migration failed", { cause: migration.error });
    expect(await summary(legacy)).toMatchObject({ summaryStatus: "building", totalCandles: null, verifiedMinutes: null });
    expect(await buildCoverageSummaryPage(db, legacy, 2)).toBe(false);
    saved = await db.selectFrom("coverage_summaries").selectAll().where("instrument_id", "=", legacy).executeTakeFirstOrThrow();
    // This fixture proves the shipped 007→008 boundary; newer migrations have
    // their own preservation tests and must not broaden its historical scope.
    migration = await migrator.migrateTo("008_aggregates");
    if (migration.error) throw new Error("aggregate upgrade failed", { cause: migration.error });
    expect(migration.results?.map((r) => r.migrationName)).toEqual(["008_aggregates"]);
  });
  afterAll(async () => {
    await db?.destroy();
    if (root) { await sql`DROP SCHEMA ${sql.id(schema)} CASCADE`.execute(root); await root.destroy(); }
  });

  it("applies exact legacy 007 before 008 and preserves an in-progress summary checkpoint", async () => {
    const ledger = await db.selectFrom("kysely_migration").select("name").orderBy("name").execute();
    expect(ledger.slice(-2).map((r) => r.name)).toEqual(["007_coverage_summaries", "008_aggregates"]);
    expect(await db.selectFrom("coverage_summaries").selectAll().where("instrument_id", "=", legacy).executeTakeFirstOrThrow()).toEqual(saved);
    await finish(legacy);
    expect(await summary(legacy)).toMatchObject({ summaryStatus: "fresh", totalCandles: 4, missingMinutes: 3, verifiedMinutes: 1, sourceRevision: "1", summaryRevision: "1" });
  });

  it("counts only committed canonical inserts, not duplicate or conflicting observations", async () => {
    const id = await instrument(); await insertCandles(db, id, [candle(0), candle(2)]);
    const before = await summary(id);
    expect(before).toMatchObject({ summaryStatus: "fresh", totalCandles: 2, missingMinutes: 1 });
    expect(await insertCandles(db, id, [candle(0), candle(0, "9")])).toEqual({ inserted: 0, conflicting: 1 });
    expect(await summary(id)).toEqual(before);
    await insertCandles(db, id, [candle(1)]);
    expect(await summary(id)).toMatchObject({ summaryStatus: "fresh", totalCandles: 3, missingMinutes: 0, summaryRevision: "2", sourceRevision: "2" });
  });

  it("resumes bounded pages with late prefix and unread-tail inserts while retaining last-good values", async () => {
    const id = await instrument(); await insertCandles(db, id, [candle(0), candle(4)]);
    await db.updateTable("coverage_summaries").set({ build_complete: false, build_total: "0", build_first: null, build_last: null,
      candle_cursor: null, verification_cursor: "0", build_verified: "0" }).where("instrument_id", "=", id).execute();
    expect(await buildCoverageSummaryPage(db, id, 1)).toBe(false);
    await insertCandles(db, id, [candle(-1), candle(1), candle(8)]);
    expect(await summary(id)).toMatchObject({ summaryStatus: "stale", totalCandles: 2, summaryRevision: "1", sourceRevision: "2" });
    await finish(id);
    expect(await summary(id)).toMatchObject({ summaryStatus: "fresh", totalCandles: 5, missingMinutes: 5, firstMinute: at(-1), lastMinute: at(8) });
  });

  it("preserves verification insert/update/delete deltas without advancing canonical revisions", async () => {
    const id = await instrument(); await insertCandles(db, id, [candle(0)]);
    const verification = await db.insertInto("gap_verifications").values({ instrument_id: id, from_ts: at(1), to_ts: at(2), kind: "no_trade", source: "repair" }).returning("id").executeTakeFirstOrThrow();
    expect(await summary(id)).toMatchObject({ summaryStatus: "fresh", verifiedMinutes: 2, sourceRevision: "1" });
    await db.updateTable("gap_verifications").set({ to_ts: at(4) }).where("id", "=", verification.id).execute();
    expect(await summary(id)).toMatchObject({ verifiedMinutes: 4, sourceRevision: "1" });
    await db.deleteFrom("gap_verifications").where("id", "=", verification.id).execute();
    expect(await summary(id)).toMatchObject({ verifiedMinutes: 0, sourceRevision: "1" });
  });

  it("serves building/unavailable nulls and status provenance without reading raw history", async () => {
    const id = await instrument(); await insertCandles(db, id, [candle(0)]);
    await db.updateTable("coverage_summaries").set({ total_candles: null, verified_minutes: null, build_complete: false }).where("instrument_id", "=", id).execute();
    let reads = 0;
    const bounded = db.withPlugin({ transformQuery: ({ node }) => {
      expect(JSON.stringify(node)).not.toMatch(/\b(?:FROM|JOIN)\s+(?:candles|gap_verifications)\b/i); reads++; return node;
    }, transformResult: ({ result }) => Promise.resolve(result) });
    const app = await buildApp({ db: bounded, apiKeys: ["summary-test"], openApiEnabled: false });
    try {
      const response = await app.inject({ url: "/v1/instruments/coverage-summary", headers: { "x-api-key": "summary-test" } });
      expect(response.statusCode).toBe(200); expect(reads).toBe(1);
      expect(response.json<{ instruments: { instrumentId: number }[] }>().instruments.find((row) => row.instrumentId === id))
        .toMatchObject({ totalCandles: null, missingMinutes: null, verifiedMinutes: null, summaryStatus: "building", summaryRevision: "1", sourceRevision: "1" });
      await db.deleteFrom("coverage_summaries").where("instrument_id", "=", id).execute();
      expect((await getCoverageSummaries(bounded)).find((row) => row.instrumentId === id)).toMatchObject({ summaryStatus: "unavailable", totalCandles: null });
    } finally { await app.close(); }
  });
});
