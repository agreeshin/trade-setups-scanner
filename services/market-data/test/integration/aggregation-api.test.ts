import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import Fastify, { type FastifyInstance } from "fastify";
import type { Kysely } from "kysely";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createApiKeyGuard } from "../../src/auth.js";
import { createDb } from "../../src/db/db.js";
import { createMigrator } from "../../src/db/migrator.js";
import type { MarketDataDB } from "../../src/db/schema.js";
import { ensureInstrument } from "../../src/storage/instruments.js";
import { registerAggregationRoutes } from "../../src/routes/aggregation.js";
import type { getAggregationJob, listAggregationTargets, readAggregateCandles } from "../../src/aggregation/storage.js";

type JobDto = Awaited<ReturnType<typeof getAggregationJob>>;
type PageDto = Awaited<ReturnType<typeof readAggregateCandles>>;
type TargetDto = Awaited<ReturnType<typeof listAggregationTargets>>;

const url = process.env.TEST_DATABASE_URL;
const headers = { "x-api-key": "aggregate-api-test" };
const fromUnix = 1767225600;

describe.skipIf(!url)("aggregate HTTP/storage contract", () => {
  let db: Kysely<MarketDataDB>; let app: FastifyInstance; let instrumentId: number;
  beforeAll(async () => {
    if (!new URL(url!).pathname.endsWith("_test")) throw new Error("Aggregate API tests require an isolated _test database");
    db = createDb(url!);
    const migration = await createMigrator(db).migrateToLatest();
    if (migration.error) throw new Error("Aggregate API migration failed", { cause: migration.error });
    instrumentId = await ensureInstrument(db, { exchangeCode: "bybit", category: "linear", symbol: `APIAGG${Date.now()}USDT` });
    app = Fastify(); registerAggregationRoutes(app, { db, requireApiKey: createApiKeyGuard([headers["x-api-key"]]) });
  });
  afterAll(async () => { await app?.close(); if (db) { if (instrumentId) await db.deleteFrom("instruments").where("id", "=", instrumentId).execute(); await db.destroy(); } });

  it("creates idempotent jobs, refuses independent live choices, and exposes status/cancellation without raw jobs", async () => {
    const payload = { instrumentId, fromUnix, toUnix: fromUnix + 3600, timeframes: ["2m", "1M"], idempotencyKey: randomUUID() };
    const created = await app.inject({ method: "POST", url: "/v1/aggregates/jobs", headers, payload });
    expect(created.statusCode, created.body).toBe(202);
    const job = created.json<{ job: JobDto }>().job;
    expect(job).toMatchObject({ instrumentId, status: "queued", fromUnix, toUnix: fromUnix + 3600, timeframes: ["2m", "1M"] });
    expect(job.effectiveToUnix).toBe(Date.parse("2026-02-01T00:00:00Z") / 1000);
    const repeated = await app.inject({ method: "POST", url: "/v1/aggregates/jobs", headers, payload });
    expect(repeated.json<{ job: JobDto }>().job.id).toBe(job.id);
    const conflict = await app.inject({ method: "POST", url: "/v1/aggregates/jobs", headers, payload: { ...payload, toUnix: fromUnix + 120 } });
    expect(conflict.statusCode).toBe(409); expect(conflict.json<{ error: string }>().error).toBe("idempotency_conflict");
    const targets = await app.inject({ url: `/v1/aggregates/targets?instrumentId=${instrumentId}`, headers });
    expect(targets.json<{ targets: TargetDto }>().targets).toHaveLength(2); expect(targets.json<{ targets: TargetDto }>().targets.every((target) => !target.enabled)).toBe(true);
    for (const enabled of [true, false]) {
      const changed = await app.inject({ method: "PUT", url: `/v1/aggregates/targets/${instrumentId}`, headers, payload: { timeframes: ["2m"], enabled } });
      expect(changed.statusCode, changed.body).toBe(409); expect(changed.json<{ error: string }>().error).toBe("managed_live_targets");
    }
    const unchanged = await app.inject({ url: `/v1/aggregates/targets?instrumentId=${instrumentId}`, headers });
    expect(unchanged.json<{ targets: TargetDto }>().targets).toEqual(targets.json<{ targets: TargetDto }>().targets);
    const status = await app.inject({ url: `/v1/aggregates/status?instrumentId=${instrumentId}`, headers });
    expect(status.statusCode, status.body).toBe(200); expect(status.json<{ pendingJobs: number }>().pendingJobs).toBe(1);
    const listed = await app.inject({ url: `/v1/aggregates/jobs?instrumentId=${instrumentId}`, headers });
    expect(listed.json<{ jobs: JobDto[] }>().jobs.map((row) => row.id)).toContain(job.id);
    const cancelled = await app.inject({ method: "POST", url: `/v1/aggregates/jobs/${job.id}/cancel`, headers });
    expect(cancelled.json<{ job: JobDto }>().job.status).toBe("cancelled");
    expect(await db.selectFrom("collection_targets").selectAll().where("instrument_id", "=", instrumentId).execute()).toEqual([]);
    expect(await db.selectFrom("backfill_jobs").selectAll().where("instrument_id", "=", instrumentId).execute()).toEqual([]);
    expect(await db.selectFrom("candles").select("instrument_id").where("instrument_id", "=", instrumentId).execute()).toEqual([]);
  });
  it("serializes exact decimals/quality, defaults to complete closed rows, and fences cursor revisions", async () => {
    const unknown = await app.inject({ url: `/v1/aggregates/candles?instrumentId=2147483647&timeframe=2m&fromUnix=${fromUnix}&toUnix=${fromUnix + 360}`, headers });
    expect(unknown.statusCode).toBe(404); expect(unknown.json<{ error: string }>().error).toBe("instrument_not_found");
    for (const [index, real] of [[0, 2], [1, 1], [2, 2]] as const) {
      const open = fromUnix + index * 120;
      await db.insertInto("aggregated_candles").values({ instrument_id: instrumentId, timeframe: "2m", open_time_unix: String(open), end_time_unix: String(open + 120),
        open: "0.123456789123456789", high: "2", low: "0.1", close: "1", volume: "3.000000000000000001", quote_turnover: "4.5",
        real_minutes: real, expected_minutes: 2, data_through_unix: String(open + real * 60), max_minute_unix: String(open + (real - 1) * 60),
        quality: { missingMinutes: 2 - real, noTradeMinutes: 0, incompleteReasons: real === 2 ? [] : ["missing_last_minute"] },
        provenance: { version: 1, source: "canonical_closed_1m", ...(index === 0 ? { highTimeUnix: open + 60, lowTimeUnix: open } : {}) },
      }).execute();
    }
    const base = `/v1/aggregates/candles?instrumentId=${instrumentId}&timeframe=2m&fromUnix=${fromUnix}&toUnix=${fromUnix + 360}&limit=1`;
    const first = await app.inject({ url: base, headers }); expect(first.statusCode, first.body).toBe(200);
    const page = first.json<PageDto>(); expect(page.candles).toHaveLength(1); expect(page.heads).toEqual([]);
    expect(page.candles[0]).toMatchObject({ highTimeUnix: fromUnix + 60, lowTimeUnix: fromUnix });
    expect(page.candles[0]).toMatchObject({ timeClosed: true, realComplete: true, realMinutes: 2, expectedMinutes: 2, candle: { open: "0.123456789123456789", volume: "3.000000000000000001" } });
    const cursor = `&afterUnix=${page.nextCursorUnix}&snapshotEpoch=${page.snapshot.epoch}&snapshotRevision=${page.snapshot.revision}`;
    const second = await app.inject({ url: base + cursor, headers }); expect(second.statusCode).toBe(200);
    expect(second.json<PageDto>().candles[0]).toMatchObject({ openTimeUnix: fromUnix + 240, highTimeUnix: null, lowTimeUnix: null });
    if (process.env.TRIANGLE_RUST_SMOKE === "1") {
      const origin = await app.listen({ host: "127.0.0.1", port: 0 });
      const { stdout } = await promisify(execFile)("cargo", ["test", "--offline", "-p", "setups-mdclient", "--test", "live_tail_smoke",
        "--", "--ignored", "--exact", "saved_triangle_extrema_http"], {
        cwd: "../setups-platform-rs", timeout: 110_000,
        env: { ...process.env, TAIL_SMOKE_URL: origin, TAIL_SMOKE_KEY: headers["x-api-key"],
          TAIL_SMOKE_INSTRUMENT: String(instrumentId), TAIL_SMOKE_FROM: String(fromUnix) },
      });
      expect(stdout).toContain("1 passed; 0 failed");
    }
    const partial = await app.inject({ url: base.replace("limit=1", "limit=10") + "&includePartial=true", headers }); expect(partial.json<PageDto>().candles).toHaveLength(3);
    await db.updateTable("aggregated_candles").set({ revision: "999999" }).where("instrument_id", "=", instrumentId).where("open_time_unix", "=", String(fromUnix)).execute();
    const stale = await app.inject({ url: base + cursor, headers }); expect(stale.statusCode).toBe(409); expect(stale.json<{ error: string }>().error).toBe("aggregate_snapshot_changed");
  });
  it("exposes a persisted disabled head even when its UTC period is old", async () => {
    await db.insertInto("aggregation_heads").values({ instrument_id: instrumentId, timeframe: "1h", open_time_unix: String(fromUnix), end_time_unix: String(fromUnix + 3600),
      open: "1", high: "1", low: "1", close: "1", volume: "1", quote_turnover: "1", real_minutes: 1, expected_minutes: 60,
      data_through_unix: String(fromUnix + 60), max_minute_unix: String(fromUnix), quality: { missingMinutes: 59, incompleteReasons: ["missing_last_minute"] },
      provenance: { version: 1, source: "canonical_closed_1m" },
    }).execute();
    const response = await app.inject({ url: `/v1/aggregates/heads?instrumentId=${instrumentId}&timeframe=1h`, headers });
    expect(response.statusCode, response.body).toBe(200);
    expect(response.json<PageDto>().heads[0]).toMatchObject({ openTimeUnix: fromUnix, stale: true, liveEnabled: false, current: true, realComplete: false });
  });
  it("keeps saved empty coverage observable without inventing OHLCV or weakening default reads", async () => {
    const open = fromUnix + 360;
    await db.insertInto("aggregated_candles").values({ instrument_id: instrumentId, timeframe: "2m", open_time_unix: String(open), end_time_unix: String(open + 120),
      open: null, high: null, low: null, close: null, volume: null, quote_turnover: null, real_minutes: 0, expected_minutes: 2,
      data_through_unix: null, max_minute_unix: null, quality: { missingMinutes: 2, noTradeMinutes: 0, incompleteReasons: ["no_real_minutes"] },
      provenance: { version: 1, source: "canonical_closed_1m" },
    }).execute();
    const query = `?instrumentId=${instrumentId}&timeframe=2m&fromUnix=${open}&toUnix=${open + 120}`;
    for (const suffix of ["", "&includePartial=true"]) {
      const candles = await app.inject({ url: `/v1/aggregates/candles${query}${suffix}`, headers });
      expect(candles.statusCode).toBe(200); expect(candles.json<PageDto>().candles).toEqual([]);
    }
    const defaults = await app.inject({ url: `/v1/aggregates/coverage${query}`, headers });
    expect(defaults.statusCode).toBe(200); expect(defaults.json<PageDto>().candles).toEqual([]);
    const coverage = await app.inject({ url: `/v1/aggregates/coverage${query}&includePartial=true`, headers });
    expect(coverage.statusCode, coverage.body).toBe(200);
    expect(coverage.json<PageDto>().candles).toHaveLength(1);
    expect(coverage.json<PageDto>().candles[0]).toMatchObject({ candle: null, realComplete: false, timeClosed: true, realMinutes: 0, expectedMinutes: 2,
      dataThroughUnix: null, maxMinuteUnix: null, quality: { missingMinutes: 2, incompleteReasons: ["no_real_minutes"] } });
  });
});
